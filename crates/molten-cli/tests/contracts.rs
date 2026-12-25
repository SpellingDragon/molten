use std::collections::HashSet;
use std::env;
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, MoltenConfig, UpstreamKind};
use molten_core::context_store::ContextStore;
use molten_core::history::PromptBlock;
use molten_core::session::BranchBook;
use molten_core::store::{RequestLogger, home_dir};
use molten_core::tasks::TaskLedger;
use molten_core::trace::TraceRecorder;
use molten_core::translate::{ModelEntry, UpstreamUsage};
use molten_drivers::{
    DriverError, OpenedSession, PromptOutcome, ReasoningDriver, SessionOpenOptions, UpdateCallback,
};
use molten_mcp::pool::{McpPoolManager, McpPoolManagerConfig};
use molten_server::{TurnEngine, build_router, start_server};
use regex::Regex;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn workspace_root() -> PathBuf {
    let runtime_root = env::var("CARGO_MANIFEST_DIR")
        .ok()
        .filter(|dir| !dir.is_empty())
        .and_then(|dir| Path::new(&dir).join("../..").canonicalize().ok());
    if let Some(resolved) = runtime_root {
        return resolved;
    }
    let compiled_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize();
    if let Ok(resolved) = compiled_root {
        return resolved;
    }
    let mut workspace = None;
    let mut current = env::current_dir().ok();
    while let Some(dir) = current {
        if dir.join("Cargo.toml").is_file() {
            workspace = Some(dir.clone());
        }
        current = dir.parent().map(Path::to_path_buf);
    }
    workspace.expect("workspace root")
}

fn collect_repo_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut sorted: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|x| x.path())).collect();
    sorted.sort();
    for path in sorted {
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if matches!(name, ".git" | "target" | ".DS_Store" | "openspec") {
            continue;
        }
        if path.is_dir() {
            collect_repo_files(&path, out);
        } else if path.is_file() {
            out.push(path);
        }
    }
}

fn contains_emoji(text: &str) -> Option<char> {
    text.chars().find(|&c| {
        let u = c as u32;
        (0x1F300..=0x1FAFF).contains(&u)
            || (0x2600..=0x27BF).contains(&u)
            || (0xFE00..=0xFE0F).contains(&u)
    })
}

fn contains_box_drawing(text: &str) -> Option<char> {
    text.chars()
        .find(|&c| ('\u{2500}'..='\u{257F}').contains(&c))
}

#[test]
fn c1_repository_hygiene_and_harness_doc_registry() {
    let root = workspace_root();
    for required in [
        "LICENSE",
        "Cargo.toml",
        "README.md",
        "AGENTS.md",
        "CONTRIBUTING.md",
        "SECURITY.md",
        "config.example.toml",
        "config.example.json",
        ".github/workflows/ci.yml",
        ".github/workflows/release.yml",
        "docs/ARCHITECTURE.md",
        "docs/PROTOCOLS.md",
        "docs/DRIVERS.md",
        "docs/OPERATIONS.md",
        "docs/harnesses/README.md",
    ] {
        assert!(
            root.join(required).is_file(),
            "missing required open-source file: {required}"
        );
    }

    let license_text = fs::read_to_string(root.join("LICENSE")).expect("read LICENSE");
    assert!(
        license_text.contains("MITNC-1.0")
            && license_text.contains("SPDX-License-Identifier: LicenseRef-MITNC-1.0"),
        "LICENSE must contain MITNC-1.0 header and SPDX identifier"
    );

    let ex_toml =
        MoltenConfig::load_from_path(&root.join("config.example.toml")).expect("example toml");
    let ex_json =
        MoltenConfig::load_from_path(&root.join("config.example.json")).expect("example json");
    assert_eq!(ex_toml.port, ex_json.port);

    let harnesses_dir = root.join("docs/harnesses");
    let harness_index =
        fs::read_to_string(harnesses_dir.join("README.md")).expect("read harnesses/README.md");
    let link_re = Regex::new(r"\]\(([a-z0-9_-]+\.md)\)").unwrap();
    let indexed_docs: HashSet<String> = link_re
        .captures_iter(&harness_index)
        .map(|c| c[1].to_string())
        .collect();

    let mut actual_docs = HashSet::new();
    let required_headings = [
        "## 1. 接入方式",
        "## 2. 请求特征",
        "## 3. 桥的处理链路",
        "## 4. 校准点",
        "## 5. 验证",
        "## 6. 已知限制",
    ];
    for entry in fs::read_dir(&harnesses_dir).expect("read harnesses dir") {
        let path = entry.expect("dir entry").path();
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if fname == "README.md" || !fname.ends_with(".md") {
            continue;
        }
        actual_docs.insert(fname.to_string());
        let doc = fs::read_to_string(&path).expect("read harness doc");
        for h in required_headings {
            assert!(
                doc.contains(h),
                "harness doc {fname} missing required heading `{h}`"
            );
        }
        assert!(
            doc.contains("```mermaid"),
            "harness doc {fname} must include at least one mermaid diagram"
        );
    }
    assert!(
        !actual_docs.is_empty(),
        "must register at least one harness"
    );
    assert_eq!(
        indexed_docs, actual_docs,
        "docs/harnesses/README.md links must match docs/harnesses/*.md 1:1"
    );

    let personal_home = home_dir().to_string_lossy().to_string();
    let mac_user_path_re = Regex::new(r"/Users/[A-Za-z0-9._-]+").unwrap();
    let secret_re = Regex::new(
        r"(?:AIzaSy[0-9A-Za-z_-]{33}|sk-ant-[0-9A-Za-z_-]{20,}|ghp_[0-9A-Za-z]{30,}|AKIA[0-9A-Z]{16})",
    )
    .unwrap();

    let mut all_files = Vec::new();
    collect_repo_files(&root, &mut all_files);
    assert!(!all_files.is_empty());

    for file in all_files {
        let rel = file
            .strip_prefix(&root)
            .unwrap_or(&file)
            .display()
            .to_string();
        let Ok(content) = fs::read_to_string(&file) else {
            continue;
        };
        if personal_home.len() > 4 && personal_home != "." {
            assert!(
                !content.contains(&personal_home),
                "leaked personal home directory in {rel}"
            );
        }
        assert!(
            !mac_user_path_re.is_match(&content),
            "leaked /Users/<name> path in {rel}"
        );
        if rel != "crates/molten-cli/tests/contracts.rs" {
            assert!(
                !secret_re.is_match(&content),
                "potential credential pattern found in {rel}"
            );
        }
        if let Some(em) = contains_emoji(&content) {
            panic!(
                "emoji character {:?} (U+{:04X}) found in {rel}",
                em, em as u32
            );
        }
        if rel.ends_with(".md")
            && let Some(bx) = contains_box_drawing(&content)
        {
            panic!(
                "ASCII/Unicode box-drawing char {:?} found in markdown {rel}; use mermaid instead",
                bx
            );
        }
    }
}

#[derive(Debug, Clone)]
struct RecordedSession {
    session_id: String,
    mcp_url: Option<String>,
    mcp_token: Option<String>,
}

#[derive(Debug, Clone)]
struct RecordedPrompt {
    session_id: String,
    blocks: Vec<PromptBlock>,
}

type PromptScript = Arc<
    dyn Fn(
            RecordedSession,
            Vec<PromptBlock>,
            UpdateCallback,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<PromptOutcome, DriverError>> + Send>,
        > + Send
        + Sync,
>;

struct MockHarnessDriver {
    caps: Mutex<CapabilitySnapshot>,
    next_session_num: AtomicUsize,
    sessions: Mutex<Vec<RecordedSession>>,
    closed_sessions: Mutex<Vec<String>>,
    cancelled_sessions: Mutex<Vec<String>>,
    prompts: Mutex<Vec<RecordedPrompt>>,
    script: Mutex<PromptScript>,
    fail_set_model: bool,
}

impl MockHarnessDriver {
    fn new(image_direct: bool, script: PromptScript) -> Arc<Self> {
        Self::new_inner(image_direct, script, false)
    }

    fn new_with_set_model_error(image_direct: bool, script: PromptScript) -> Arc<Self> {
        Self::new_inner(image_direct, script, true)
    }

    fn new_inner(image_direct: bool, script: PromptScript, fail_set_model: bool) -> Arc<Self> {
        let mut snap = MoltenConfig::default().default_capabilities();
        snap.image_direct = image_direct;
        snap.fallback.image_direct = !image_direct;
        Arc::new(Self {
            caps: Mutex::new(snap),
            next_session_num: AtomicUsize::new(1),
            sessions: Mutex::new(Vec::new()),
            closed_sessions: Mutex::new(Vec::new()),
            cancelled_sessions: Mutex::new(Vec::new()),
            prompts: Mutex::new(Vec::new()),
            script: Mutex::new(script),
            fail_set_model,
        })
    }

    fn prompt_count(&self) -> usize {
        self.prompts.lock().unwrap().len()
    }

    fn recorded_prompts(&self) -> Vec<RecordedPrompt> {
        self.prompts.lock().unwrap().clone()
    }

    fn closed_count(&self) -> usize {
        self.closed_sessions.lock().unwrap().len()
    }

    fn parse_mcp_spec(opts: &SessionOpenOptions) -> (Option<String>, Option<String>) {
        let Some(first) = opts.mcp_servers.first() else {
            return (None, None);
        };
        let Some(args) = first.get("args").and_then(Value::as_array) else {
            return (None, None);
        };
        let url = args.get(1).and_then(Value::as_str).map(ToOwned::to_owned);
        let tok = args.get(2).and_then(Value::as_str).map(ToOwned::to_owned);
        (url, tok)
    }
}

#[async_trait]
impl ReasoningDriver for MockHarnessDriver {
    fn kind(&self) -> UpstreamKind {
        UpstreamKind::ClaudeCode
    }

    fn display_name(&self) -> &'static str {
        "mock-harness"
    }

    fn capabilities(&self) -> CapabilitySnapshot {
        self.caps.lock().unwrap().clone()
    }

    fn set_capabilities(&self, snapshot: CapabilitySnapshot) {
        *self.caps.lock().unwrap() = snapshot;
    }

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
        Ok(vec![
            ModelEntry {
                id: "claude-sonnet-4-6".into(),
                name: "Claude Sonnet 4.6".into(),
            },
            ModelEntry {
                id: "claude-haiku-4-5".into(),
                name: "Claude Haiku 4.5".into(),
            },
        ])
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let n = self.next_session_num.fetch_add(1, Ordering::SeqCst);
        let sid = format!("mock-sess-{n}");
        let (mcp_url, mcp_token) = Self::parse_mcp_spec(&opts);
        self.sessions.lock().unwrap().push(RecordedSession {
            session_id: sid.clone(),
            mcp_url,
            mcp_token,
        });
        Ok(OpenedSession {
            session_id: sid,
            models: self.list_models().await?,
        })
    }

    async fn load_session(
        &self,
        session_id: &str,
        opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError> {
        let (mcp_url, mcp_token) = Self::parse_mcp_spec(&opts);
        self.sessions.lock().unwrap().push(RecordedSession {
            session_id: session_id.to_string(),
            mcp_url,
            mcp_token,
        });
        Ok(OpenedSession {
            session_id: session_id.to_string(),
            models: self.list_models().await?,
        })
    }

    async fn set_model(&self, _session_id: &str, _model_id: &str) -> Result<(), DriverError> {
        if self.fail_set_model {
            return Err(DriverError::Rpc(
                "Unknown config option: reasoning_effort".to_string(),
            ));
        }
        Ok(())
    }

    async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        _timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        self.prompts.lock().unwrap().push(RecordedPrompt {
            session_id: session_id.to_string(),
            blocks: blocks.clone(),
        });
        let rec = self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|s| s.session_id == session_id)
            .cloned()
            .unwrap_or(RecordedSession {
                session_id: session_id.to_string(),
                mcp_url: None,
                mcp_token: None,
            });
        let handler = self.script.lock().unwrap().clone();
        handler(rec, blocks, on_update).await
    }

    fn cancel(&self, session_id: &str) {
        self.cancelled_sessions
            .lock()
            .unwrap()
            .push(session_id.to_string());
    }

    async fn close_session(&self, session_id: &str, _timeout_ms: u64) {
        self.closed_sessions
            .lock()
            .unwrap()
            .push(session_id.to_string());
    }

    async fn shutdown(&self) {}
}

struct TestGateway {
    _tmp: TempDir,
    state_dir: PathBuf,
    addr: SocketAddr,
    key: String,
    engine: Arc<TurnEngine>,
    driver: Arc<MockHarnessDriver>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl TestGateway {
    async fn start(image_direct: bool, script: PromptScript) -> Self {
        Self::start_inner(image_direct, script, false).await
    }

    async fn start_with_failing_set_model(script: PromptScript) -> Self {
        Self::start_inner(false, script, true).await
    }

    async fn start_inner(image_direct: bool, script: PromptScript, fail_set_model: bool) -> Self {
        let tmp = tempdir().expect("tempdir");
        let state_dir = tmp.path().to_path_buf();
        let key = "molten_test_contract_gateway_key".to_string();
        let mut cfg = MoltenConfig {
            host: "127.0.0.1".into(),
            port: 0,
            key: key.clone(),
            min_interval_ms: 0,
            jitter_ms: 0,
            upstream: "claude-code".into(),
            ..Default::default()
        };
        cfg.acp.mcp_only = false;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        cfg.port = addr.port();

        let logger = Arc::new(RequestLogger::new(&state_dir));
        let task_ledger = Arc::new(TaskLedger::new(&state_dir));
        let book = Arc::new(BranchBook::new(&state_dir));
        let context_store = Arc::new(ContextStore::new(
            &state_dir,
            Some(3_600_000),
            Some(50),
            Some(32 * 1024 * 1024),
        ));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir));
        let exe_path = PathBuf::from(env!("CARGO_BIN_EXE_molten"));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: state_dir.clone(),
                exe_path,
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 200,
                mcp_notify_timeout_ms: 1_000,
                compaction_max_block_reads: 8,
                safe_shutdown: true,
            },
            logger.clone(),
            task_ledger.clone(),
            context_store.clone(),
            book.clone(),
        );
        mcp_pool.set_port(addr.port());

        let driver = if fail_set_model {
            MockHarnessDriver::new_with_set_model_error(image_direct, script)
        } else {
            MockHarnessDriver::new(image_direct, script)
        };
        let dyn_driver: Arc<dyn ReasoningDriver> = driver.clone();
        let engine = TurnEngine::new(
            cfg,
            state_dir.clone(),
            Some(dyn_driver),
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        engine.ensure_driver_ready().await.expect("driver ready");

        let router = build_router(engine.clone());
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        Self {
            _tmp: tmp,
            state_dir,
            addr,
            key,
            engine,
            driver,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    fn read_request_logs(&self) -> Vec<Value> {
        let Ok(raw) = fs::read_to_string(self.state_dir.join("requests.jsonl")) else {
            return Vec::new();
        };
        raw.lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }

    async fn stop(&mut self) {
        self.engine.shutdown("test_end").await;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(j) = self.join.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), j).await;
        }
    }
}

async fn call_internal_mcp(url: &str, token: &str, payload: Value) -> (u16, Value) {
    let client = reqwest::Client::new();
    let resp = client
        .post(url)
        .header("x-bridge-mcp-token", token)
        .json(&payload)
        .send()
        .await
        .expect("internal mcp post");
    let code = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    (code, body)
}

#[tokio::test]
async fn c2_branch_creation_mcp_catalog_and_multi_protocol_continuation() {
    let observed_tools: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let observed_env: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let tools_capture = observed_tools.clone();
    let env_capture = observed_env.clone();

    let script: PromptScript = Arc::new(move |sess, _blocks, on_update| {
        let tools_capture = tools_capture.clone();
        let env_capture = env_capture.clone();
        Box::pin(async move {
            if let (Some(url), Some(tok)) = (&sess.mcp_url, &sess.mcp_token) {
                let (code, list_val) =
                    call_internal_mcp(url, tok, json!({ "method": "tools/list" })).await;
                assert_eq!(code, 200);
                let names: Vec<String> = list_val["tools"]
                    .as_array()
                    .expect("tools array")
                    .iter()
                    .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
                    .collect();
                *tools_capture.lock().unwrap() = names;

                let (rc_code, rc_val) = call_internal_mcp(
                    url,
                    tok,
                    json!({
                        "method": "tools/call",
                        "requestId": "req-rt-1",
                        "conversationId": sess.session_id,
                        "name": "get_runtime_context",
                        "arguments": { "section": "environment" }
                    }),
                )
                .await;
                assert_eq!(rc_code, 200);
                let env_txt = rc_val["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                if !env_txt.is_empty() {
                    *env_capture.lock().unwrap() = env_txt;
                }
            }
            on_update(json!({
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": "Analyzing workspace." }
            }));
            on_update(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "Turn reply OK." }
            }));
            Ok(PromptOutcome {
                response: "Turn reply OK.".into(),
                stop_reason: Some("end_turn".into()),
                usage: Some(UpstreamUsage {
                    input_tokens: 300,
                    cached_read_tokens: 50,
                    output_tokens: 40,
                    thought_tokens: 15,
                    total_tokens: None,
                }),
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let unauth = client
        .get(gw.url("/v1/models"))
        .header("authorization", "Bearer wrong_key")
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status().as_u16(), 401);

    let models_res = client
        .get(gw.url("/v1/models"))
        .header("authorization", format!("Bearer {}", gw.key))
        .send()
        .await
        .unwrap();
    assert_eq!(models_res.status().as_u16(), 200);

    let client_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "description": "Read a workspace file",
                "parameters": { "type": "object", "properties": { "file_path": { "type": "string" } } }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "description": "Execute shell command",
                "parameters": { "type": "object", "properties": { "command": { "type": "string" } } }
            }
        }
    ]);

    let turn1_body = json!({
        "model": "claude-sonnet-4-6",
        "tools": client_tools,
        "messages": [
            { "role": "system", "content": "System rules v1." },
            {
                "role": "user",
                "content": "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\nprimary_repo=/workspace/demo\n</system-reminder>\nExplain the workspace layout."
            }
        ]
    });

    let r1 = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "client-conv-c2")
        .json(&turn1_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status().as_u16(), 200);
    let r1_json: Value = r1.json().await.unwrap();
    assert_eq!(
        r1_json["choices"][0]["message"]["content"],
        "Turn reply OK."
    );

    let exposed = observed_tools.lock().unwrap().clone();
    for expected in [
        "Read",
        "Bash",
        "harness_control_plane",
        "get_runtime_context",
        "get_context_block",
        "task_result",
    ] {
        assert!(
            exposed.iter().any(|n| n == expected),
            "MCP catalog missing {expected}: {exposed:?}"
        );
    }
    assert!(
        observed_env
            .lock()
            .unwrap()
            .contains("primary_repo=/workspace/demo"),
        "get_runtime_context must serve volatile environment block"
    );
    assert_eq!(gw.engine.book.size(), 1);

    let first_prompt_text = gw.driver.recorded_prompts()[0]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !first_prompt_text.contains("Earlier conversation"),
        "first turn must not inject spurious history separator"
    );

    let turn2_body = json!({
        "model": "claude-sonnet-4-6",
        "tools": client_tools,
        "messages": [
            { "role": "system", "content": "System rules v2 updated." },
            {
                "role": "user",
                "content": "<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# Environment\nprimary_repo=/workspace/demo\ngit_head=abc1234\n</system-reminder>\nExplain the workspace layout."
            },
            { "role": "assistant", "content": "Turn reply OK." },
            { "role": "user", "content": "Now inspect the second crate." }
        ]
    });
    let r2 = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "client-conv-c2")
        .json(&turn2_body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status().as_u16(), 200);
    assert_eq!(gw.engine.book.size(), 1);

    let prompts = gw.driver.recorded_prompts();
    assert_eq!(prompts.len(), 2);
    assert_eq!(
        prompts[0].session_id, prompts[1].session_id,
        "turn 2 must continue on the same upstream session despite volatile block refresh"
    );
    let second_text = prompts[1]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(second_text.contains("System rules v2 updated."));
    assert!(second_text.contains("Now inspect the second crate."));
    assert!(
        !second_text.contains("Explain the workspace layout."),
        "incremental continuation must not replay turn 1 user text"
    );

    let anth_sse = client
        .post(gw.url("/v1/messages"))
        .header("x-api-key", &gw.key)
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": true,
            "max_tokens": 1024,
            "messages": [{ "role": "user", "content": "Stream via Anthropic Messages" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(anth_sse.status().as_u16(), 200);
    let sse_text = anth_sse.text().await.unwrap();
    assert!(sse_text.contains("event: message_start"));
    assert!(sse_text.contains("thinking_delta"));
    assert!(sse_text.contains("Turn reply OK."));
    assert!(sse_text.contains("event: message_stop"));

    let resp_api = client
        .post(gw.url("/v1/responses"))
        .header("authorization", format!("Bearer {}", gw.key))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "input": "Hello via OpenAI Responses API"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_api.status().as_u16(), 200);
    let resp_json: Value = resp_api.json().await.unwrap();
    assert_eq!(resp_json["object"], "response");

    gw.stop().await;
}

#[tokio::test]
async fn c3_ephemeral_isolation_compaction_readonly_mcp_and_quote_immunity() {
    let compaction_tools_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let comp_tools_cl = compaction_tools_seen.clone();

    let script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let comp_tools_cl = comp_tools_cl.clone();
        Box::pin(async move {
            let joined = blocks
                .iter()
                .filter_map(|b| match b {
                    PromptBlock::Text { text } => Some(text.as_str()),
                    PromptBlock::Image { .. } => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            if joined.contains("context checkpoint compaction")
                && let (Some(url), Some(tok)) = (&sess.mcp_url, &sess.mcp_token)
            {
                let (code, list_val) =
                    call_internal_mcp(url, tok, json!({ "method": "tools/list" })).await;
                assert_eq!(code, 200);
                let names: Vec<String> = list_val["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
                    .collect();
                *comp_tools_cl.lock().unwrap() = names;
            }
            Ok(PromptOutcome {
                response: "Completed.".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let main_t1 = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c3-main")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Start main engineering session." }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(main_t1.status().as_u16(), 200);
    assert_eq!(gw.engine.book.size(), 1);
    let main_sid = gw.engine.book.all()[0].session_id.clone();

    for eph_body in [
        json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Create a concise title for an AI coding-assistant session based on the transcript." }]
        }),
        json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Suggestion engine for an AI assistant's input box. Propose next prompt." }]
        }),
        json!({
            "model": "claude-sonnet-4-6",
            "messages": [
                { "role": "system", "content": "REVIEW_POLICY You are the final authorization reviewer for exactly one pending tool call." },
                { "role": "user", "content": "Tool: Bash" }
            ]
        }),
    ] {
        let res = client
            .post(gw.url("/v1/chat/completions"))
            .header("authorization", format!("Bearer {}", gw.key))
            .header("x-session-id", "c3-main")
            .json(&eph_body)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status().as_u16(), 200);
    }

    let large_compaction = json!({
        "model": "claude-sonnet-4-6",
        "tools": [{
            "type": "function",
            "function": { "name": "Bash", "parameters": { "type": "object" } }
        }],
        "messages": [
            { "role": "user", "content": "X".repeat(38_000) },
            { "role": "assistant", "content": "Earlier output." },
            { "role": "user", "content": "You are performing a context checkpoint compaction. Summarize prior progress." }
        ]
    });
    let comp_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-deepseek-harness-compact", "1")
        .json(&large_compaction)
        .send()
        .await
        .unwrap();
    assert_eq!(comp_res.status().as_u16(), 200);
    assert_eq!(
        *compaction_tools_seen.lock().unwrap(),
        vec!["get_context_block".to_string()],
        "large compaction must mount read-only get_context_block and zero write tools"
    );

    assert_eq!(
        gw.engine.book.size(),
        1,
        "ephemeral side-channels must not add branches to BranchBook"
    );
    assert!(gw.driver.closed_count() >= 4);

    let quoted_followup = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c3-main")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "messages": [
                { "role": "user", "content": "Start main engineering session." },
                { "role": "assistant", "content": "Completed." },
                { "role": "user", "content": "In anchors.rs, explain why strings like `Create a concise title for an AI coding-assistant session` are anchored only at paragraph start." }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(quoted_followup.status().as_u16(), 200);
    let last_prompt = gw.driver.recorded_prompts().last().cloned().unwrap();
    assert_eq!(
        last_prompt.session_id, main_sid,
        "normal message quoting side-channel phrase mid-sentence must continue on main branch"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c3b_ephemeral_set_model_failure_cleans_busy_and_live_sessions() {
    let script: PromptScript = Arc::new(|_, _, _| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "unexpected".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let mut gw = TestGateway::start_with_failing_set_model(script).await;
    let client = reqwest::Client::new();

    let res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c3b-eph-fail")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "messages": [{ "role": "user", "content": "Create a concise title for an AI coding-assistant session based on the transcript." }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 502);

    let health: Value = client
        .get(gw.url("/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        health["busySessions"], 0,
        "failed ephemeral session setup must not leak busySessions: {health}"
    );
    assert_eq!(
        health["liveCount"], 0,
        "failed ephemeral session setup must not leak live sessions: {health}"
    );
    assert_eq!(gw.driver.prompt_count(), 0);

    gw.stop().await;
}

#[tokio::test]
async fn c4_c8_compaction_checkpoint_externalization_and_tool_choice_none_zero_phantom() {
    let paged_block_content: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let paged_cl = paged_block_content.clone();
    let none_tools_count: Arc<Mutex<Option<usize>>> = Arc::new(Mutex::new(None));
    let none_tools_cl = none_tools_count.clone();

    let cb_re = Regex::new(r"\[context-block id=(cb-[a-z0-9]+)").unwrap();

    let script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let paged_cl = paged_cl.clone();
        let none_tools_cl = none_tools_cl.clone();
        let cb_re = cb_re.clone();
        Box::pin(async move {
            let joined = blocks
                .iter()
                .filter_map(|b| match b {
                    PromptBlock::Text { text } => Some(text.as_str()),
                    PromptBlock::Image { .. } => None,
                })
                .collect::<Vec<_>>()
                .join("\n");

            if let (Some(url), Some(tok)) = (&sess.mcp_url, &sess.mcp_token) {
                if let Some(caps) = cb_re.captures(&joined) {
                    let bid = caps[1].to_string();
                    let (code, val) = call_internal_mcp(
                        url,
                        tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-cb-1",
                            "conversationId": sess.session_id,
                            "name": "get_context_block",
                            "arguments": { "block_id": bid, "offset": 0, "limit": 1024 }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    *paged_cl.lock().unwrap() =
                        val["content"][0]["text"].as_str().unwrap_or("").to_string();
                } else if joined.contains("Verify zero phantom pointers") {
                    let (_, list_val) =
                        call_internal_mcp(url, tok, json!({ "method": "tools/list" })).await;
                    *none_tools_cl.lock().unwrap() =
                        Some(list_val["tools"].as_array().map_or(0, Vec::len));
                }
            }

            Ok(PromptOutcome {
                response: "Checked.".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let c4_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": [{ "type": "function", "function": { "name": "Read", "parameters": { "type": "object" } } }],
            "messages": [
                {
                    "role": "user",
                    "content": "This session is being continued from a previous conversation that ran out of context.\nSummary: built core crate."
                },
                { "role": "assistant", "content": format!("LARGE_PRIOR_MARKER_{}", "Z".repeat(38_000)) },
                { "role": "user", "content": "Continue with server integration." }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(c4_res.status().as_u16(), 200);
    let c4_prompt = gw.driver.recorded_prompts()[0]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(c4_prompt.contains("=== Compaction boundary"));
    assert!(c4_prompt.contains("[context-block id=cb-"));
    assert!(c4_prompt.contains("Continue with server integration."));
    assert!(
        paged_block_content
            .lock()
            .unwrap()
            .contains("LARGE_PRIOR_MARKER_"),
        "persisted cb-* block must be readable via loopback get_context_block"
    );

    let c8_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tool_choice": "none",
            "tools": [{ "type": "function", "function": { "name": "Read", "parameters": { "type": "object" } } }],
            "messages": [
                { "role": "user", "content": "Y".repeat(42_000) },
                { "role": "assistant", "content": "Prior reply." },
                { "role": "user", "content": "Verify zero phantom pointers." }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(c8_res.status().as_u16(), 200);
    assert_eq!(
        *none_tools_count.lock().unwrap(),
        Some(0),
        "tool_choice=none must expose 0 MCP tools"
    );
    let c8_prompt = gw.driver.recorded_prompts()[1]
        .blocks
        .iter()
        .filter_map(|b| match b {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!c8_prompt.contains("cb-"));
    assert!(c8_prompt.contains("[omitted"));

    gw.stop().await;
}

#[tokio::test]
async fn c5_c7_c9_tool_batching_suspend_replay_conflict_spill_and_dual_ledger() {
    let tool_outputs_received: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let received_cl = tool_outputs_received.clone();

    let script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let received_cl = received_cl.clone();
        Box::pin(async move {
            let url = sess.mcp_url.expect("mcp_url");
            let tok = sess.mcp_token.expect("mcp_token");
            let sid = sess.session_id.clone();

            let url2 = url.clone();
            let tok2 = tok.clone();
            let sid2 = sid.clone();

            let call_a = tokio::spawn(async move {
                call_internal_mcp(
                    &url,
                    &tok,
                    json!({
                        "method": "tools/call",
                        "requestId": "mcp-call-1",
                        "conversationId": sid,
                        "name": "Read",
                        "arguments": { "file_path": "/workspace/Cargo.toml" }
                    }),
                )
                .await
            });
            let call_b = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                call_internal_mcp(
                    &url2,
                    &tok2,
                    json!({
                        "method": "tools/call",
                        "requestId": "mcp-call-2",
                        "conversationId": sid2,
                        "name": "Bash",
                        "arguments": { "command": "cargo test", "timeout": 600_000 }
                    }),
                )
                .await
            });

            let (r1, r2) = tokio::join!(call_a, call_b);
            let (code1, val1) = r1.unwrap();
            let (code2, val2) = r2.unwrap();
            assert_eq!(code1, 200);
            assert_eq!(code2, 200);
            received_cl.lock().unwrap().push(
                val1["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
            );
            received_cl.lock().unwrap().push(
                val2["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
            );

            Ok(PromptOutcome {
                response: "Both tools analyzed.".into(),
                stop_reason: Some("end_turn".into()),
                usage: Some(UpstreamUsage {
                    input_tokens: 1_600,
                    cached_read_tokens: 400,
                    output_tokens: 220,
                    thought_tokens: 50,
                    total_tokens: None,
                }),
                image_direct_supported: None,
            })
        })
    });

    let mut gw = TestGateway::start(false, script).await;
    let client = reqwest::Client::new();

    let tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": { "type": "string" },
                        "timeout": { "type": "number" },
                        "run_in_background": { "type": "boolean" }
                    }
                }
            }
        }
    ]);

    let req1 = json!({
        "model": "claude-sonnet-4-6",
        "tools": tools,
        "messages": [
            { "role": "user", "content": "Read Cargo.toml and run cargo test." }
        ]
    });

    let suspend_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&req1)
        .send()
        .await
        .unwrap();
    assert_eq!(suspend_res.status().as_u16(), 200);
    let suspend_json: Value = suspend_res.json().await.unwrap();
    assert_eq!(suspend_json["choices"][0]["finish_reason"], "tool_calls");
    let tool_calls = suspend_json["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("batched tool_calls");
    assert_eq!(
        tool_calls.len(),
        2,
        "50ms/25ms batching window must coalesce parallel MCP calls"
    );
    assert!(suspend_json["usage"]["prompt_tokens"].as_u64().unwrap() > 0);
    assert!(suspend_json["usage"]["magpie_estimated"].is_object());

    let bash_tc = tool_calls
        .iter()
        .find(|tc| tc["function"]["name"] == "Bash")
        .expect("Bash tool call");
    let bash_args: Value =
        serde_json::from_str(bash_tc["function"]["arguments"].as_str().unwrap()).unwrap();
    let clamped_ok = bash_args
        .get("run_in_background")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || bash_args
            .get("timeout")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            <= 120_000;
    assert!(
        clamped_ok,
        "C7: Bash 600s timeout must be guarded: {bash_args}"
    );

    let prompt_calls_before_replay = gw.driver.prompt_count();
    let replay_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&req1)
        .send()
        .await
        .unwrap();
    assert_eq!(replay_res.status().as_u16(), 200);
    let replay_json: Value = replay_res.json().await.unwrap();
    assert_eq!(
        replay_json["choices"][0]["message"]["tool_calls"],
        suspend_json["choices"][0]["message"]["tool_calls"]
    );
    assert_eq!(
        gw.driver.prompt_count(),
        prompt_calls_before_replay,
        "tool_replay must not re-invoke upstream driver.prompt"
    );

    let conflict_req = json!({
        "model": "claude-sonnet-4-6",
        "tools": tools,
        "messages": [
            { "role": "user", "content": "Read Cargo.toml and run cargo test." },
            {
                "role": "assistant",
                "content": Value::Null,
                "tool_calls": tool_calls
            }
        ]
    });
    let conflict_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&conflict_req)
        .send()
        .await
        .unwrap();
    assert_eq!(conflict_res.status().as_u16(), 409);

    let read_id = tool_calls
        .iter()
        .find(|tc| tc["function"]["name"] == "Read")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let bash_id = bash_tc["id"].as_str().unwrap().to_string();
    let huge_bash_out = (1..=450)
        .map(|i| format!("test case {i} ... ok (0.01s)"))
        .collect::<Vec<_>>()
        .join("\n");

    let resume_req = json!({
        "model": "claude-sonnet-4-6",
        "tools": tools,
        "messages": [
            { "role": "user", "content": "Read Cargo.toml and run cargo test." },
            {
                "role": "assistant",
                "content": Value::Null,
                "tool_calls": tool_calls
            },
            { "role": "tool", "tool_call_id": read_id, "content": "[workspace]\nresolver = \"2\"" },
            { "role": "tool", "tool_call_id": bash_id, "content": huge_bash_out }
        ]
    });
    let final_res = client
        .post(gw.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw.key))
        .header("x-session-id", "c5-chain")
        .json(&resume_req)
        .send()
        .await
        .unwrap();
    assert_eq!(final_res.status().as_u16(), 200);
    let final_json: Value = final_res.json().await.unwrap();
    assert_eq!(
        final_json["choices"][0]["message"]["content"],
        "Both tools analyzed."
    );

    let outputs = tool_outputs_received.lock().unwrap().clone();
    assert_eq!(outputs.len(), 2);
    assert!(outputs[1].len() <= 8192);
    let spill_receipt: Value = serde_json::from_str(&outputs[1]).expect("spill json receipt");
    assert_eq!(spill_receipt["status"], "spilled");
    assert!(Path::new(spill_receipt["output_file"].as_str().unwrap()).is_file());

    let u2 = &final_json["usage"];
    let p2 = u2["prompt_tokens"].as_u64().unwrap();
    let c2 = u2["prompt_tokens_details"]["cached_tokens"]
        .as_u64()
        .unwrap_or(0);
    let est_in = u2["magpie_estimated"]["prompt_tokens"]
        .as_u64()
        .unwrap_or(0);
    let def_in = u2["magpie_deferred"]["prompt_tokens"].as_u64().unwrap_or(0);
    let reconciled_in = (p2 - c2).saturating_sub(est_in) + def_in + c2;
    assert_eq!(
        reconciled_in,
        1_600 + 400,
        "C9: terminal dual-ledger usage must reconcile to exact upstream ground truth"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c6_read_image_direct_and_fallback_interrupt_branches() {
    let png_data_url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

    let direct_content_seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let direct_seen_cl = direct_content_seen.clone();
    let direct_script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let direct_seen_cl = direct_seen_cl.clone();
        Box::pin(async move {
            let url = sess.mcp_url.unwrap();
            let tok = sess.mcp_token.unwrap();
            let (code, val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "img-call-1",
                    "conversationId": sess.session_id,
                    "name": "Read",
                    "arguments": { "file_path": "/workspace/diagram.png" }
                }),
            )
            .await;
            assert_eq!(code, 200);
            *direct_seen_cl.lock().unwrap() =
                val["content"].as_array().cloned().unwrap_or_default();
            Ok(PromptOutcome {
                response: "Inspected image directly.".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw_direct = TestGateway::start(true, direct_script).await;
    let client = reqwest::Client::new();
    let tools = json!([{
        "type": "function",
        "function": { "name": "Read", "parameters": { "type": "object" } }
    }]);

    let s1: Value = client
        .post(gw_direct.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_direct.key))
        .header("x-session-id", "c6-direct")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [{ "role": "user", "content": "Inspect diagram.png" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tcalls = s1["choices"][0]["message"]["tool_calls"].clone();
    let call_id = tcalls[0]["id"].as_str().unwrap().to_string();

    let s2: Value = client
        .post(gw_direct.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_direct.key))
        .header("x-session-id", "c6-direct")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [
                { "role": "user", "content": "Inspect diagram.png" },
                { "role": "assistant", "content": Value::Null, "tool_calls": tcalls },
                { "role": "tool", "tool_call_id": call_id, "content": "Image file read." },
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "[Image from Read]" },
                        { "type": "image_url", "image_url": { "url": png_data_url } }
                    ]
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        s2["choices"][0]["message"]["content"],
        "Inspected image directly."
    );
    assert!(
        direct_content_seen
            .lock()
            .unwrap()
            .iter()
            .any(|c| c["type"] == "image"),
        "image_direct=true must attach inline image block directly to MCP tool response"
    );
    let direct_logs = gw_direct.read_request_logs();
    assert!(
        direct_logs
            .iter()
            .any(|l| l["how"] == "tool_resume" && l["why"] == "tool-image")
    );
    gw_direct.stop().await;

    let call_round = Arc::new(AtomicUsize::new(0));
    let round_cl = call_round.clone();
    let fallback_script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let round_cl = round_cl.clone();
        Box::pin(async move {
            let r = round_cl.fetch_add(1, Ordering::SeqCst);
            if r == 0 {
                let url = sess.mcp_url.unwrap();
                let tok = sess.mcp_token.unwrap();
                let _ = call_internal_mcp(
                    &url,
                    &tok,
                    json!({
                        "method": "tools/call",
                        "requestId": "img-call-fb",
                        "conversationId": sess.session_id,
                        "name": "Read",
                        "arguments": { "file_path": "/workspace/diagram.png" }
                    }),
                )
                .await;
                Ok(PromptOutcome {
                    response: String::new(),
                    stop_reason: Some("cancelled".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            } else {
                let has_img = blocks
                    .iter()
                    .any(|b| matches!(b, PromptBlock::Image { .. }));
                assert!(
                    has_img,
                    "fallback tool_interrupt prompt must deliver inline PromptBlock::Image"
                );
                Ok(PromptOutcome {
                    response: "Inspected image via fallback interrupt.".into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            }
        })
    });

    let mut gw_fb = TestGateway::start(false, fallback_script).await;
    let fb1: Value = client
        .post(gw_fb.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_fb.key))
        .header("x-session-id", "c6-fb")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [{ "role": "user", "content": "Inspect diagram.png" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let fb_tcalls = fb1["choices"][0]["message"]["tool_calls"].clone();
    let fb_call_id = fb_tcalls[0]["id"].as_str().unwrap().to_string();

    let fb2: Value = client
        .post(gw_fb.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {}", gw_fb.key))
        .header("x-session-id", "c6-fb")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "messages": [
                { "role": "user", "content": "Inspect diagram.png" },
                { "role": "assistant", "content": Value::Null, "tool_calls": fb_tcalls },
                { "role": "tool", "tool_call_id": fb_call_id, "content": "Image file read." },
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "[Image from Read]" },
                        { "type": "image_url", "image_url": { "url": png_data_url } }
                    ]
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        fb2["choices"][0]["message"]["content"],
        "Inspected image via fallback interrupt."
    );
    let fb_logs = gw_fb.read_request_logs();
    assert!(
        fb_logs
            .iter()
            .any(|l| l["how"] == "tool_interrupt" && l["why"] == "tool-image"),
        "image_direct=false must classify as tool_interrupt with why=tool-image"
    );
    gw_fb.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_cli_subcommands_and_real_acp_subprocess_with_mcp_stdio() {
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let bin = PathBuf::from(env!("CARGO_BIN_EXE_molten"));

    let gen_out = Command::new(&bin)
        .args([
            "set-key",
            "--dir",
            state_dir.to_str().unwrap(),
            "--generate-gateway-key",
        ])
        .output()
        .expect("run set-key --generate-gateway-key");
    assert!(gen_out.status.success());
    let loaded_after_gen =
        MoltenConfig::load_from_path(&state_dir.join("config.toml")).expect("generated config");
    assert!(loaded_after_gen.key.starts_with("molten_"));

    let mut api_key_child = Command::new(&bin)
        .args(["set-key", "--dir", state_dir.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn set-key stdin");
    api_key_child
        .stdin
        .take()
        .unwrap()
        .write_all(b"dummy_test_gemini_key_1234567890\n")
        .unwrap();
    let api_out = api_key_child.wait_with_output().unwrap();
    assert!(api_out.status.success());
    assert!(state_dir.join("api_key").is_file());

    let mut hook_child = Command::new(&bin)
        .arg("hook-gate")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn hook-gate");
    hook_child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"toolCall":{"name":"run_command","args":{"CommandLine":"ls"}}}"#)
        .unwrap();
    let hook_out = hook_child.wait_with_output().unwrap();
    assert!(hook_out.status.success());
    let hook_dec: Value = serde_json::from_slice(&hook_out.stdout).expect("hook json");
    assert_eq!(hook_dec["decision"], "deny");

    let python_ok = Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !python_ok {
        return;
    }

    let fake_acp_path = state_dir.join("fake_acp_driver.py");
    let fake_acp_script = r#"#!/usr/bin/env python3
import json, subprocess, sys

sessions = {}

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        sid = f"acp-real-{len(sessions) + 1}"
        sessions[sid] = params.get("mcpServers") or []
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "models": {"availableModels": [{"modelId": "gemini-2.5-pro-high", "name": "Gemini 2.5 Pro (High)"}]}
            }
        })
    elif method == "session/set_model":
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {"closed": True}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        mcps = sessions.get(sid) or []
        prompt_text = " ".join(b.get("text", "") for b in (params.get("prompt") or []) if b.get("type") == "text")
        answer = "ACP direct reply."
        if mcps and "USE_ECHO_TOOL" in prompt_text:
            spec = mcps[0]
            proc = subprocess.Popen(
                [spec["command"]] + spec["args"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}) + "\n")
            proc.stdin.flush()
            _ = json.loads(proc.stdout.readline())

            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
            proc.stdin.flush()
            _ = json.loads(proc.stdout.readline())

            proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "EchoTool",
                    "arguments": {"msg": "ping-loopback"},
                    "_meta": {"antigravity.google/conversation_id": sid}
                }
            }) + "\n")
            proc.stdin.flush()
            call_res = json.loads(proc.stdout.readline())
            tool_txt = call_res["result"]["content"][0]["text"]
            proc.stdin.close()
            proc.wait(timeout=5)
            answer = f"ACP echoed: {tool_txt}"

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": answer}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    fs::write(&fake_acp_path, fake_acp_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_acp_path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: loaded_after_gen.key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "acp".into(),
        ..Default::default()
    };
    cfg.acp.bin = fake_acp_path.to_string_lossy().to_string();
    cfg.acp.profile = Some(molten_core::config::AcpProfile::Generic);
    cfg.acp.args = Vec::new();
    cfg.acp.mcp_only = true;
    cfg.acp.mcp_ready_wait_ms = Some(0);

    let (mut running, _) = start_server(
        cfg.clone(),
        state_dir.clone(),
        bin.clone(),
        std::collections::HashMap::new(),
    )
    .await
    .expect("start_server with fake ACP");

    assert!(
        state_dir.join("workspace/.agents/hooks.json").is_file(),
        "mcp_only=true must generate PreToolUse hooks.json"
    );

    cfg.port = running.addr.port();
    let live_cfg_path = state_dir.join("live.toml");
    fs::write(&live_cfg_path, toml::to_string_pretty(&cfg).unwrap()).unwrap();

    let doc_out = Command::new(&bin)
        .args([
            "doctor",
            "--dir",
            state_dir.to_str().unwrap(),
            "--config",
            live_cfg_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run doctor --json");
    assert!(doc_out.status.success());
    let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
    assert_eq!(doc_json["ok"], true);

    let st_out = Command::new(&bin)
        .args([
            "status",
            "--dir",
            state_dir.to_str().unwrap(),
            "--config",
            live_cfg_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run status --json");
    assert!(st_out.status.success());
    let st_json: Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["server"], "running");

    let client = reqwest::Client::new();
    let anth_url = format!("http://{}/v1/messages", running.addr);
    let anth_tools = json!([{
        "name": "EchoTool",
        "description": "Echo message back",
        "input_schema": { "type": "object", "properties": { "msg": { "type": "string" } } }
    }]);

    let leg1: Value = client
        .post(&anth_url)
        .header("x-api-key", &cfg.key)
        .json(&json!({
            "model": "gemini-2.5-pro",
            "max_tokens": 1024,
            "tools": anth_tools,
            "messages": [{ "role": "user", "content": "Please USE_ECHO_TOOL now." }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(leg1["stop_reason"], "tool_use");
    let tool_use = leg1["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "tool_use")
        .expect("tool_use block");
    let tool_use_id = tool_use["id"].as_str().unwrap().to_string();
    assert_eq!(tool_use["name"], "EchoTool");

    let leg2: Value = client
        .post(&anth_url)
        .header("x-api-key", &cfg.key)
        .json(&json!({
            "model": "gemini-2.5-pro",
            "max_tokens": 1024,
            "tools": anth_tools,
            "messages": [
                { "role": "user", "content": "Please USE_ECHO_TOOL now." },
                { "role": "assistant", "content": leg1["content"] },
                {
                    "role": "user",
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": tool_use_id,
                        "content": "pong-from-downstream-client"
                    }]
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(leg2["stop_reason"], "end_turn");
    assert_eq!(
        leg2["content"][0]["text"],
        "ACP echoed: pong-from-downstream-client"
    );

    running.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c10_dual_backend_coexistence_and_dsh_acp_mock_acceptance() {
    let python_ok = Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !python_ok {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let bin = PathBuf::from(env!("CARGO_BIN_EXE_molten"));

    let fake_agy_path = state_dir.join("fake_agy_acp.py");
    let fake_agy_script = r#"#!/usr/bin/env python3
import json, sys

sessions = {}

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        sid = f"agy-sess-{len(sessions) + 1}"
        sessions[sid] = {"model": "gemini-2.5-pro-high"}
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "models": {
                    "availableModels": [
                        {"modelId": "gemini-2.5-pro-high", "name": "Gemini 2.5 Pro (High)"}
                    ]
                }
            }
        })
    elif method == "session/set_model":
        sid = params.get("sessionId")
        if sid in sessions:
            sessions[sid]["model"] = params.get("modelId") or "gemini-2.5-pro-high"
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {"closed": True}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        txt = " ".join(b.get("text", "") for b in (params.get("prompt") or []) if b.get("type") == "text")
        reply = f"AGY handled: {txt.strip()}"
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": reply}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    fs::write(&fake_agy_path, fake_agy_script).unwrap();

    let fake_dsh_path = state_dir.join("fake_dsh_cli.py");
    let fake_dsh_script = r#"#!/usr/bin/env python3
import json, os, subprocess, sys

argv = sys.argv[1:]
if len(argv) < 4 or argv[0] != "--profile" or argv[1] != "acp" or argv[2] != "--patch":
    sys.stderr.write(f"unexpected dsh argv: {argv}\n")
    sys.exit(2)
patch_file = argv[3]
with open(patch_file, "r", encoding="utf-8") as f:
    patch_text = f.read()
if "- id: tool-bash\n  disabled: true" not in patch_text:
    sys.stderr.write("dsh patch missing tool-bash disable\n")
    sys.exit(3)

sessions = {}

def build_config_options(cur_model, cur_effort):
    return [
        {
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": cur_model,
            "options": [
                {
                    "group": "deepseek-official",
                    "name": "deepseek-official",
                    "options": [
                        {
                            "value": json.dumps(["deepseek-official", "deepseek-flash"]),
                            "name": "deepseek-flash"
                        },
                        {
                            "value": json.dumps(["deepseek-official", "deepseek-v4-pro"]),
                            "name": "deepseek-v4-pro"
                        }
                    ]
                },
                {
                    "group": "magpie",
                    "name": "magpie",
                    "options": [
                        {
                            "value": json.dumps(["magpie", "gembridge/gemini-4-neon"]),
                            "name": "gembridge/gemini-4-neon"
                        }
                    ]
                },
                {
                    "group": "magpie-anthropic",
                    "name": "magpie-anthropic",
                    "options": [
                        {
                            "value": json.dumps(["magpie-anthropic", "molten/claude-opus-5-5"]),
                            "name": "molten/claude-opus-5-5"
                        }
                    ]
                }
            ]
        },
        {
            "id": "reasoning_effort",
            "name": "Thinking",
            "category": "thought_level",
            "type": "select",
            "currentValue": cur_effort,
            "options": [
                {"value": "off", "name": "Off"},
                {"value": "low", "name": "Low"},
                {"value": "high", "name": "High"},
                {"value": "max", "name": "Max"}
            ]
        }
    ]

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") or {}
    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "dsh-acp", "version": "0.1.0"},
                "agentCapabilities": {
                    "loadSession": True,
                    "mcpCapabilities": {"http": True, "sse": True},
                    "promptCapabilities": {"image": True, "embeddedContext": True},
                    "sessionCapabilities": {"resume": {}, "list": {}}
                }
            }
        })
    elif method == "session/new":
        sid = f"dsh-sess-{len(sessions) + 1}"
        cur_m = json.dumps(["deepseek-official", "deepseek-flash"])
        cur_e = "high"
        sessions[sid] = {
            "mcp": params.get("mcpServers") or [],
            "cwd": params.get("cwd") or "",
            "model": cur_m,
            "effort": cur_e,
        }
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "configOptions": build_config_options(cur_m, cur_e)
            }
        })
    elif method == "session/resume":
        sid = params.get("sessionId")
        cwd = params.get("cwd") or ""
        if not cwd:
            send({"jsonrpc": "2.0", "id": rid, "error": {"code": -32602, "message": "cwd required"}})
            continue
        st = sessions.setdefault(sid, {
            "mcp": params.get("mcpServers") or [],
            "cwd": cwd,
            "model": json.dumps(["deepseek-official", "deepseek-flash"]),
            "effort": "high",
        })
        if params.get("mcpServers"):
            st["mcp"] = params.get("mcpServers")
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "configOptions": build_config_options(st["model"], st["effort"])
            }
        })
    elif method == "session/set_config_option":
        sid = params.get("sessionId")
        cid = params.get("configId")
        val = params.get("value")
        st = sessions[sid]
        if cid == "model":
            st["model"] = val
        elif cid == "reasoning_effort":
            st["effort"] = val
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "configOptions": build_config_options(st["model"], st["effort"])
            }
        })
    elif method == "session/list":
        items = [{"sessionId": k, "cwd": v["cwd"]} for k, v in sessions.items()]
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessions": items}})
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "session/prompt":
        sid = params.get("sessionId")
        st = sessions[sid]
        mcps = st.get("mcp") or []
        prompt_text = " ".join(b.get("text", "") for b in (params.get("prompt") or []) if b.get("type") == "text")
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_thought_chunk",
                    "content": {"type": "text", "text": "Analyzing request in dsh."}
                }
            }
        })
        if mcps and "DSH_USE_ECHO" in prompt_text:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "dsh_tc_1",
                        "title": "mcp__local_mcp__EchoTool",
                        "kind": "other",
                        "status": "in_progress",
                        "rawInput": {"msg": "dsh-ping"}
                    }
                }
            })
            spec = mcps[0]
            child_env = os.environ.copy()
            for item in (spec.get("env") or []):
                if isinstance(item, dict) and "name" in item and "value" in item:
                    child_env[item["name"]] = item["value"]
            proc = subprocess.Popen(
                [spec["command"]] + spec["args"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                env=child_env,
                text=True,
            )
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}) + "\n")
            proc.stdin.flush()
            init_res = json.loads(proc.stdout.readline())
            assert init_res["result"]["capabilities"]["tools"]["listChanged"] is True

            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}}) + "\n")
            proc.stdin.flush()
            ping_res = json.loads(proc.stdout.readline())
            assert ping_res["result"] == {}

            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}) + "\n")
            proc.stdin.flush()
            _ = json.loads(proc.stdout.readline())

            proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "EchoTool",
                    "arguments": {"msg": "dsh-ping"}
                }
            }) + "\n")
            proc.stdin.flush()
            call_res = json.loads(proc.stdout.readline())
            tool_txt = call_res["result"]["content"][0]["text"]
            proc.stdin.close()
            proc.wait(timeout=5)
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "dsh_tc_1",
                        "status": "completed"
                    }
                }
            })
            answer = f"DSH echoed: {tool_txt}"
        else:
            parsed_m = json.loads(st["model"])[1]
            answer = f"DSH[{parsed_m}/{st['effort']}] saw: {prompt_text.strip()}"

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": sid,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": answer}
                }
            }
        })
        send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
"#;
    fs::write(&fake_dsh_path, fake_dsh_script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_agy_path, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&fake_dsh_path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: "molten_test_dual_backend_key_999".into(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "acp".into(),
        ..Default::default()
    };
    cfg.acp.bin = fake_agy_path.to_string_lossy().to_string();
    cfg.acp.profile = Some(molten_core::config::AcpProfile::Generic);
    cfg.acp.args = Vec::new();
    cfg.acp.mcp_only = true;
    cfg.acp.mcp_ready_wait_ms = Some(0);

    cfg.dsh.enabled = true;
    cfg.dsh.bin = "python3".into();
    cfg.dsh.entry_script = Some(fake_dsh_path.to_string_lossy().to_string());
    cfg.dsh.mcp_only = true;
    cfg.dsh.mcp_ready_wait_ms = Some(0);
    cfg.dsh.exclude_providers = vec!["magpie".into()];

    let (mut running, _) = start_server(
        cfg.clone(),
        state_dir.clone(),
        bin.clone(),
        std::collections::HashMap::new(),
    )
    .await
    .expect("start_server with dual backends acp + dsh");

    assert!(
        state_dir.join("dsh-molten.patch.yml").is_file(),
        "dsh-molten.patch.yml must be created for secondary dsh backend"
    );
    assert!(
        state_dir.join("workspace/.agents/hooks.json").is_file()
            && state_dir.join("workspace/hooks.json").is_file(),
        "mcp_only=true must write both .agents/hooks.json and workspace/hooks.json"
    );

    cfg.port = running.addr.port();
    let live_cfg_path = state_dir.join("dual_live.toml");
    fs::write(&live_cfg_path, toml::to_string_pretty(&cfg).unwrap()).unwrap();

    let doc_out = Command::new(&bin)
        .args([
            "doctor",
            "--dir",
            state_dir.to_str().unwrap(),
            "--config",
            live_cfg_path.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run doctor --json for dual backend");
    assert!(doc_out.status.success());
    let doc_json: Value = serde_json::from_slice(&doc_out.stdout).unwrap();
    assert_eq!(doc_json["ok"], true);
    let check_names: Vec<&str> = doc_json["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .collect();
    assert!(check_names.contains(&"upstream_acp"));
    assert!(check_names.contains(&"secondary_dsh"));

    let client = reqwest::Client::new();
    let base_url = format!("http://{}", running.addr);

    let health: Value = client
        .get(format!("{base_url}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["ok"], true);
    let backends: Vec<&str> = health["backends"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|b| b["id"].as_str())
        .collect();
    assert_eq!(backends, vec!["acp", "dsh"]);

    let models_res: Value = client
        .get(format!("{base_url}/v1/models"))
        .bearer_auth(&cfg.key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let model_items = models_res["data"].as_array().unwrap();
    let model_ids: Vec<&str> = model_items
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(
        model_ids.contains(&"gemini-2.5-pro"),
        "expected acp model in /v1/models, got {model_ids:?}"
    );
    assert!(
        model_ids.contains(&"deepseek-flash") && model_ids.contains(&"deepseek-v4-pro"),
        "expected dsh models in /v1/models, got {model_ids:?}"
    );
    assert!(
        !model_ids
            .iter()
            .any(|id| id.contains("gembridge") || id.starts_with("molten/")),
        "exclude_providers=['magpie'] must strip magpie & magpie-anthropic self-loop models from dsh catalog: {model_ids:?}"
    );
    let ds_entry = model_items
        .iter()
        .find(|m| m["id"] == "deepseek-flash")
        .unwrap();
    assert_eq!(ds_entry["owned_by"], "deepseek");

    // 1. DSH loopback MCP tool call round-trip WITHOUT _meta + plumbing filter check
    let chat_url = format!("{base_url}/v1/chat/completions");
    let chat_tools = json!([{
        "type": "function",
        "function": {
            "name": "EchoTool",
            "description": "Echo msg",
            "parameters": { "type": "object", "properties": { "msg": { "type": "string" } } }
        }
    }]);
    let dsh_leg1: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "dsh-tool-sess")
        .json(&json!({
            "model": "deepseek-flash",
            "tools": chat_tools,
            "messages": [{ "role": "user", "content": "Run DSH_USE_ECHO right now." }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dsh_leg1["choices"][0]["finish_reason"], "tool_calls");
    let reasoning1 = dsh_leg1["choices"][0]["message"]["reasoning_content"]
        .as_str()
        .unwrap_or("");
    assert!(
        !reasoning1.contains("mcp__local_mcp__"),
        "dsh tool_call title must not leak mcp__local_mcp__ into reasoning_content: {reasoning1}"
    );
    let tc = &dsh_leg1["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(tc["function"]["name"], "EchoTool");
    let tc_id = tc["id"].as_str().unwrap().to_string();

    let dsh_leg2: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "dsh-tool-sess")
        .json(&json!({
            "model": "deepseek-flash",
            "tools": chat_tools,
            "messages": [
                { "role": "user", "content": "Run DSH_USE_ECHO right now." },
                dsh_leg1["choices"][0]["message"],
                {
                    "role": "tool",
                    "tool_call_id": tc_id,
                    "content": "pong-from-dsh-client"
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dsh_leg2["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        dsh_leg2["choices"][0]["message"]["content"],
        "DSH echoed: pong-from-dsh-client"
    );

    // 2. Concurrent execution across acp and dsh (explicit backend/model-effort selector)
    let fut_acp = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "conc-acp")
        .json(&json!({
            "model": "acp/gemini-2.5-pro",
            "messages": [{ "role": "user", "content": "Ping primary ACP." }]
        }))
        .send();
    let fut_dsh = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "conc-dsh")
        .json(&json!({
            "model": "dsh/deepseek-v4-pro-max",
            "messages": [{ "role": "user", "content": "Ping secondary DSH." }]
        }))
        .send();
    let (res_acp, res_dsh) = tokio::join!(fut_acp, fut_dsh);
    let body_acp: Value = res_acp.unwrap().json().await.unwrap();
    let body_dsh: Value = res_dsh.unwrap().json().await.unwrap();
    assert!(
        body_acp["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("AGY handled:")
    );
    assert!(
        body_dsh["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("DSH[deepseek-v4-pro/max]"),
        "expected dsh model+effort switch via session/set_config_option, got {body_dsh}"
    );

    // 3. Mid-session cross-backend switch (acp -> dsh) on the same X-Session-Id
    let sw1: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "cross-backend-sess")
        .json(&json!({
            "model": "gemini-2.5-pro",
            "messages": [{ "role": "user", "content": "Remember token ALPHA-739." }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sw1_reply = sw1["choices"][0]["message"]["content"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(sw1_reply.contains("AGY handled:"));

    let sw2: Value = client
        .post(&chat_url)
        .bearer_auth(&cfg.key)
        .header("x-session-id", "cross-backend-sess")
        .json(&json!({
            "model": "deepseek-flash",
            "messages": [
                { "role": "user", "content": "Remember token ALPHA-739." },
                { "role": "assistant", "content": sw1_reply },
                { "role": "user", "content": "Confirm migrated history." }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sw2_reply = sw2["choices"][0]["message"]["content"].as_str().unwrap();
    assert!(
        sw2_reply.contains("DSH[deepseek-flash/") && sw2_reply.contains("ALPHA-739"),
        "cross-backend switch must replay full history onto dsh: {sw2_reply}"
    );

    let req_log =
        fs::read_to_string(state_dir.join("requests.jsonl")).expect("read requests.jsonl");
    let log_entries: Vec<Value> = req_log
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(
        log_entries
            .iter()
            .any(|e| e["why"] == "backend-switch" && e["backend"] == "dsh"),
        "requests.jsonl must record why='backend-switch' with backend='dsh': {log_entries:?}"
    );

    running.stop().await;
}

#[tokio::test]
async fn distributed_plane_executes_c_tools_and_suspends_client_ui_tools_to_a() {
    use molten_core::planes::{ExecutionPlaneSpec, PlaneEndpointSpec};
    use molten_core::ssh_auth::SshAuthVerifier;
    use molten_server::mcp_serve::{
        McpServeBackend, McpServeState, McpServeToolResult, mcp_serve_router,
    };
    use std::future::Future;
    use std::pin::Pin;

    struct RemoteGpuMcpBackend {
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    }

    impl McpServeBackend for RemoteGpuMcpBackend {
        fn list_tools(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<Value>, String>> + Send + '_>> {
            Box::pin(async {
                Ok(vec![
                    json!({
                        "name": "Read",
                        "description": "Read file on remote GPU plane",
                        "inputSchema": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": { "file_path": { "type": "string" } },
                            "required": ["file_path"]
                        }
                    }),
                    json!({
                        "name": "Edit",
                        "description": "Edit file on remote GPU plane",
                        "inputSchema": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "file_path": { "type": "string" },
                                "old_string": { "type": "string" },
                                "new_string": { "type": "string" }
                            },
                            "required": ["file_path", "old_string", "new_string"]
                        }
                    }),
                ])
            })
        }

        fn call_tool(
            &self,
            name: String,
            arguments: Value,
        ) -> Pin<Box<dyn Future<Output = McpServeToolResult> + Send + '_>> {
            let calls = Arc::clone(&self.calls);
            Box::pin(async move {
                calls
                    .lock()
                    .unwrap()
                    .push((name.clone(), arguments.clone()));
                if arguments.get("_molten_plane").is_some() || arguments.get("workdir").is_some() {
                    return McpServeToolResult {
                        content: vec![json!({ "type": "text", "text": "polluted args on C" })],
                        is_error: true,
                    };
                }
                match name.as_str() {
                    "Read" => McpServeToolResult {
                        content: vec![json!({ "type": "text", "text": "version = \"0.9.0\"" })],
                        is_error: false,
                    },
                    "Edit" => McpServeToolResult {
                        content: vec![
                            json!({ "type": "text", "text": "Edited Cargo.toml on gpu_linux" }),
                        ],
                        is_error: false,
                    },
                    other => McpServeToolResult {
                        content: vec![
                            json!({ "type": "text", "text": format!("unknown tool on C: {other}") }),
                        ],
                        is_error: true,
                    },
                }
            })
        }
    }

    let tmp_c = tempdir().expect("tempdir c");
    let c_calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let c_state = Arc::new(McpServeState {
        path: "/mcp".to_string(),
        static_key: String::new(),
        allow_open_loopback: true,
        ssh_auth: Arc::new(SshAuthVerifier::new(
            tmp_c.path().to_path_buf(),
            None,
            Vec::new(),
            3600,
            false,
            String::new(),
        )),
        backend: Arc::new(RemoteGpuMcpBackend {
            calls: Arc::clone(&c_calls),
        }),
    });
    let c_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind c");
    let c_addr = c_listener.local_addr().expect("c addr");
    let c_server = tokio::spawn(async move {
        let _ = axum::serve(
            c_listener,
            mcp_serve_router(c_state).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let script: PromptScript = Arc::new(move |sess, _blocks, on_update| {
        Box::pin(async move {
            let url = sess.mcp_url.expect("mcp_url");
            let tok = sess.mcp_token.expect("mcp_token");

            let (st_r, read_val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "req-c-read",
                    "conversationId": sess.session_id,
                    "name": "Read",
                    "arguments": { "file_path": "Cargo.toml" }
                }),
            )
            .await;
            assert_eq!(st_r, 200);
            assert_eq!(read_val["isError"], json!(false));
            assert_eq!(read_val["content"][0]["text"], json!("version = \"0.9.0\""));

            let (st_ask, ask_val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "req-a-ask",
                    "conversationId": sess.session_id,
                    "name": "AskUserQuestion",
                    "arguments": { "question": "Which version should we bump to?" }
                }),
            )
            .await;
            assert_eq!(st_ask, 200);
            assert_eq!(ask_val["isError"], json!(false));
            let chosen_tag = ask_val["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_string();

            let (st_e, edit_val) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "req-c-edit",
                    "conversationId": sess.session_id,
                    "name": "Edit",
                    "arguments": {
                        "file_path": "Cargo.toml",
                        "old_string": "0.9.0",
                        "new_string": chosen_tag
                    }
                }),
            )
            .await;
            assert_eq!(st_e, 200);
            assert_eq!(edit_val["isError"], json!(false));

            let reply = format!("Updated Cargo.toml on gpu_linux to {chosen_tag}");
            on_update(json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": reply }
            }));
            Ok(PromptOutcome {
                response: reply,
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let tmp_b = tempdir().expect("tempdir b");
    let state_dir = tmp_b.path().to_path_buf();
    let key = "molten_test_distributed_abc_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        default_plane: Some("gpu_linux".into()),
        execution_planes: vec![ExecutionPlaneSpec {
            id: "gpu_linux".into(),
            description: "Remote GPU host".into(),
            params: serde_json::Map::new(),
            inject_plane_key: true,
        }],
        plane_endpoints: vec![PlaneEndpointSpec {
            plane_id: "gpu_linux".into(),
            mcp_url: format!("http://{c_addr}/mcp"),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        }],
        ..Default::default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind b");
    let b_addr = listener.local_addr().expect("b addr");
    cfg.port = b_addr.port();

    let logger = Arc::new(RequestLogger::new(&state_dir));
    let task_ledger = Arc::new(TaskLedger::new(&state_dir));
    let book = Arc::new(BranchBook::new(&state_dir));
    let context_store = Arc::new(ContextStore::new(
        &state_dir,
        Some(3_600_000),
        Some(50),
        Some(32 * 1024 * 1024),
    ));
    let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir));
    let mcp_pool = McpPoolManager::new(
        McpPoolManagerConfig {
            dir: state_dir.clone(),
            exe_path: PathBuf::from(env!("CARGO_BIN_EXE_molten")),
            max_live_mcp_sessions: 16,
            mcp_ready_wait_ms: 0,
            mcp_ready_retries: 0,
            mcp_shutdown_timeout_ms: 200,
            mcp_notify_timeout_ms: 1_000,
            compaction_max_block_reads: 8,
            safe_shutdown: true,
        },
        logger.clone(),
        task_ledger.clone(),
        context_store.clone(),
        book.clone(),
    );
    mcp_pool.set_port(b_addr.port());

    let driver = MockHarnessDriver::new(false, script);
    let dyn_driver: Arc<dyn ReasoningDriver> = driver;
    let engine = TurnEngine::new(
        cfg,
        state_dir,
        Some(dyn_driver),
        None,
        book,
        task_ledger,
        context_store,
        Some(mcp_pool),
        trace_recorder,
        logger,
    );
    engine.ensure_driver_ready().await.expect("driver ready");
    let router = build_router(engine.clone());
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let b_server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let a_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Edit",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "old_string": { "type": "string" },
                        "new_string": { "type": "string" }
                    },
                    "required": ["file_path", "old_string", "new_string"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "AskUserQuestion",
                "parameters": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } },
                    "required": ["question"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "ExitPlanMode",
                "parameters": {
                    "type": "object",
                    "properties": { "plan": { "type": "string" } }
                }
            }
        }
    ]);

    let client = reqwest::Client::new();
    let chat_url = format!("http://{b_addr}/v1/chat/completions");

    let leg1_resp = client
        .post(&chat_url)
        .bearer_auth(&key)
        .header("x-session-id", "abc-distributed-guard-sess")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": a_tools,
            "messages": [{ "role": "user", "content": "Inspect Cargo.toml, ask me for version, then bump it." }]
        }))
        .send()
        .await
        .expect("leg1 send");
    assert_eq!(leg1_resp.status().as_u16(), 200);
    let leg1: Value = leg1_resp.json().await.expect("leg1 json");
    assert_eq!(leg1["choices"][0]["finish_reason"], "tool_calls");
    let tcalls = leg1["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("tool_calls");
    assert_eq!(tcalls.len(), 1);
    assert_eq!(tcalls[0]["function"]["name"], "AskUserQuestion");
    let ask_args: Value =
        serde_json::from_str(tcalls[0]["function"]["arguments"].as_str().unwrap())
            .expect("parse ask args");
    assert_eq!(
        ask_args,
        json!({ "question": "Which version should we bump to?" }),
        "AskUserQuestion arguments returned to A must not contain _molten_plane"
    );

    let tc_id = tcalls[0]["id"].as_str().unwrap().to_string();
    let leg2_resp = client
        .post(&chat_url)
        .bearer_auth(&key)
        .header("x-session-id", "abc-distributed-guard-sess")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "tools": a_tools,
            "messages": [
                { "role": "user", "content": "Inspect Cargo.toml, ask me for version, then bump it." },
                leg1["choices"][0]["message"],
                { "role": "tool", "tool_call_id": tc_id, "content": "2.0.0" }
            ]
        }))
        .send()
        .await
        .expect("leg2 send");
    assert_eq!(leg2_resp.status().as_u16(), 200);
    let leg2: Value = leg2_resp.json().await.expect("leg2 json");
    assert_eq!(leg2["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        leg2["choices"][0]["message"]["content"],
        json!("Updated Cargo.toml on gpu_linux to 2.0.0")
    );

    let recorded_on_c = c_calls.lock().unwrap().clone();
    assert_eq!(
        recorded_on_c.len(),
        2,
        "Only Read and Edit must hit C; AskUserQuestion must never hit C: {recorded_on_c:?}"
    );
    assert_eq!(recorded_on_c[0].0, "Read");
    assert_eq!(recorded_on_c[1].0, "Edit");
    assert_eq!(recorded_on_c[1].1["new_string"], json!("2.0.0"));

    engine.shutdown("test_end").await;
    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), b_server).await;
    c_server.abort();
}

// ---------------------------------------------------------------------------
// C11: cold harness execution + dual visibility end-to-end contracts
// ---------------------------------------------------------------------------

const C11_VAULT_SECRET: &str = "sk-live-9f8e7d6c5b4a3210";

const FAKE_HARNESS_CLI_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import urllib.request

base_url = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("OPENAI_BASE_URL", "")
api_key = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("OPENAI_API_KEY", "")
workspace = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] else os.getcwd()
spawn_log = sys.argv[4] if len(sys.argv) > 4 else ""
stop_log = sys.argv[5] if len(sys.argv) > 5 else ""
calls_log = sys.argv[6] if len(sys.argv) > 6 else ""

if spawn_log:
    with open(spawn_log, "a", encoding="utf-8") as handle:
        handle.write(str(os.getpid()) + "\n")

opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def tool_schemas():
    def entry(name, description, prop, required):
        return {
            "type": "function",
            "function": {
                "name": name,
                "description": description,
                "parameters": {
                    "type": "object",
                    "properties": {prop: {"type": "string"}},
                    "required": [required],
                },
            },
        }

    return [
        entry("Read", "Read a workspace file", "file_path", "file_path"),
        entry("Bash", "Run a workspace command", "command", "command"),
    ]


def post_chat(messages):
    payload = {
        "model": "molten-fake-harness",
        "stream": False,
        "messages": messages,
        "tools": tool_schemas(),
    }
    request = urllib.request.Request(
        base_url.rstrip("/") + "/v1/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
    )
    request.add_header("content-type", "application/json")
    request.add_header("authorization", "Bearer " + api_key)
    with opener.open(request, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def execute_tool(name, arguments):
    if calls_log:
        with open(calls_log, "a", encoding="utf-8") as handle:
            handle.write(
                json.dumps({"tool": name, "arguments": arguments}, sort_keys=True) + "\n"
            )
    if name == "Read":
        path = arguments.get("file_path", "")
        full = path if os.path.isabs(path) else os.path.join(workspace, path)
        with open(full, "r", encoding="utf-8") as handle:
            return "read:" + handle.read()
    if name == "Bash":
        completed = subprocess.run(
            arguments.get("command", ""),
            shell=True,
            cwd=workspace,
            capture_output=True,
            text=True,
        )
        output = (completed.stdout + completed.stderr).strip()
        return "bash:" + str(completed.returncode) + ":" + output
    return "unknown:" + str(name)


def main():
    messages = [{"role": "user", "content": "run workspace tool"}]
    while True:
        try:
            reply = post_chat(messages)
        except Exception as exc:
            if stop_log:
                with open(stop_log, "a", encoding="utf-8") as handle:
                    handle.write("error:" + str(exc) + "\n")
            return 0
        message = reply["choices"][0]["message"]
        calls = message.get("tool_calls") or []
        if not calls:
            if stop_log:
                with open(stop_log, "a", encoding="utf-8") as handle:
                    handle.write(str(message.get("content") or "stop") + "\n")
            return 0
        call = calls[0]
        name = call["function"]["name"]
        arguments = json.loads(call["function"]["arguments"] or "{}")
        result = execute_tool(name, arguments)
        messages.append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": call["id"],
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)},
            }],
        })
        messages.append({
            "role": "tool",
            "tool_call_id": call["id"],
            "content": result,
        })


if __name__ == "__main__":
    sys.exit(main())
"##;

#[derive(Default)]
struct ColdScriptObservations {
    tools_seen: Vec<String>,
    first_tool_result: String,
    second_tool_result: String,
}

struct ColdPlaneGateway {
    addr: SocketAddr,
    key: String,
    engine: Arc<TurnEngine>,
    driver: Arc<MockHarnessDriver>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl ColdPlaneGateway {
    async fn start(
        mut cfg: MoltenConfig,
        state_dir: PathBuf,
        script: PromptScript,
        execution_fabric: Option<Arc<molten_mcp::fabric::ExecutionFabricRegistry>>,
    ) -> Self {
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        let key = cfg.key.clone();
        let vault_redaction = cfg.features.vault_redaction;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        cfg.port = addr.port();

        let logger = Arc::new(RequestLogger::new(&state_dir));
        let task_ledger = Arc::new(TaskLedger::new(&state_dir));
        let book = Arc::new(BranchBook::new(&state_dir));
        let context_store = Arc::new(ContextStore::new(
            &state_dir,
            Some(3_600_000),
            Some(50),
            Some(32 * 1024 * 1024),
        ));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: state_dir.clone(),
                exe_path: PathBuf::from(env!("CARGO_BIN_EXE_molten")),
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 200,
                mcp_notify_timeout_ms: 1_000,
                compaction_max_block_reads: 8,
                safe_shutdown: true,
            },
            logger.clone(),
            task_ledger.clone(),
            context_store.clone(),
            book.clone(),
        );
        mcp_pool.set_port(addr.port());
        if let Some(fabric) = execution_fabric {
            mcp_pool.set_execution_fabric(fabric);
        }
        let driver = MockHarnessDriver::new(false, script);
        let dyn_driver: Arc<dyn ReasoningDriver> = driver.clone();
        let engine = TurnEngine::new(
            cfg,
            state_dir,
            Some(dyn_driver),
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        engine.ensure_driver_ready().await.expect("driver ready");
        if vault_redaction {
            engine.set_vault_store(Arc::new(molten_core::vault::SessionVaultStore::new()));
        }
        let router = build_router(engine.clone());
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        Self {
            addr,
            key,
            engine,
            driver,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    async fn stop(&mut self) {
        self.engine.shutdown("test_end").await;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(j) = self.join.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), j).await;
        }
    }
}

impl Drop for ColdPlaneGateway {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

fn python_available() -> bool {
    std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn chmod_executable(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mut permissions = fs::metadata(path).expect("script metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(path, permissions).expect("chmod script");
    }
}

fn write_fake_harness_cli(path: &Path) {
    fs::write(path, FAKE_HARNESS_CLI_SCRIPT).expect("write fake harness CLI script");
    chmod_executable(path);
}

fn write_mock_ssh_script(path: &Path, log_path: &Path) {
    let log_literal = serde_json::to_string(&log_path.to_string_lossy().into_owned())
        .expect("serialize ssh log path");
    let script = format!(
        r##"#!/usr/bin/env python3
import json
import os
import sys

LOG_PATH = {log_literal}

with open(LOG_PATH, "a", encoding="utf-8") as handle:
    handle.write(json.dumps(sys.argv[1:]) + "\n")

if len(sys.argv) < 2:
    sys.exit(2)

os.execv("/bin/sh", ["sh", "-c", sys.argv[-1]])
"##
    );
    fs::write(path, script).expect("write mock ssh script");
    chmod_executable(path);
}

fn count_log_lines(path: &Path) -> usize {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count()
}

fn read_ssh_argv_log(path: &Path) -> Vec<Vec<String>> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    raw.lines()
        .filter_map(|line| {
            let value: Value = serde_json::from_str(line).ok()?;
            let argv = value.as_array()?;
            Some(
                argv.iter()
                    .filter_map(|item| item.as_str().map(ToOwned::to_owned))
                    .collect(),
            )
        })
        .collect()
}

fn argv_flag_value<'a>(argv: &'a [String], flag: &str) -> Option<&'a str> {
    let index = argv.iter().position(|item| item == flag)?;
    argv.get(index + 1).map(String::as_str)
}

fn extract_vault_handle(text: &str) -> Option<String> {
    const PREFIX: &str = "$MOLTEN_VAULT_";
    let start = text.find(PREFIX)?;
    let tail = &text[start + PREFIX.len()..];
    let hex: String = tail.chars().take(16).collect();
    if hex.len() == 16 && hex.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(format!("{PREFIX}{hex}"))
    } else {
        None
    }
}

fn sh_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "'\\''"))
}

fn percent_encode_query_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'~' | b'/' | b':' | b'{' | b'}' | b','
            )
        {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

async fn wait_until<F>(mut predicate: F, timeout: Duration) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if predicate() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

async fn plane_mcp_cli_tool_call(
    gw: &ColdPlaneGateway,
    state_dir: &Path,
    plane: &str,
    session: &str,
    name: &str,
    arguments: Value,
) -> Value {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let hub = gw.base_url();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["plane-mcp", "--plane", plane])
        .args(["--hub", &hub])
        .args(["--key", &gw.key])
        .args(["--dir", state_dir.to_str().expect("plane-mcp state dir")])
        .args(["--session", session])
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn plane-mcp");
    let mut stdin = child.stdin.take().expect("plane-mcp stdin");
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().expect("plane-mcp stdout"));
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
    });
    let mut line = serde_json::to_vec(&request).expect("encode plane-mcp request");
    line.push(b'\n');
    stdin
        .write_all(&line)
        .await
        .expect("write plane-mcp request");
    stdin.flush().await.expect("flush plane-mcp request");
    let mut reply_line = String::new();
    let read = tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut reply_line))
        .await
        .expect("plane-mcp reply timeout")
        .expect("plane-mcp reply read");
    assert!(read > 0, "plane-mcp closed stdout without replying");
    let reply: Value = serde_json::from_str(reply_line.trim()).expect("plane-mcp reply json");
    drop(stdin);
    drop(stdout);
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
    reply
}

async fn plane_mcp_http_tool_call(
    client: &reqwest::Client,
    gw: &ColdPlaneGateway,
    plane: &str,
    session: Option<&str>,
    name: &str,
    arguments: Value,
) -> Value {
    let mut request = client
        .post(gw.url(&format!("/v1/planes/{plane}/mcp")))
        .bearer_auth(&gw.key)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        }));
    if let Some(session) = session {
        request = request.header("x-molten-session", session);
    }
    let resp = request.send().await.expect("plane mcp tools/call send");
    assert_eq!(resp.status().as_u16(), 200, "plane mcp tools/call status");
    resp.json::<Value>()
        .await
        .expect("plane mcp tools/call json")
}

async fn plane_mcp_http_tools_list(
    client: &reqwest::Client,
    gw: &ColdPlaneGateway,
    plane: &str,
) -> Value {
    let resp = client
        .post(gw.url(&format!("/v1/planes/{plane}/mcp")))
        .bearer_auth(&gw.key)
        .json(&json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list" }))
        .send()
        .await
        .expect("plane mcp tools/list send");
    assert_eq!(resp.status().as_u16(), 200, "plane mcp tools/list status");
    resp.json::<Value>()
        .await
        .expect("plane mcp tools/list json")
}

fn tool_names_from_list(list_val: &Value) -> Vec<String> {
    list_val["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(ToOwned::to_owned))
        .collect()
}

#[tokio::test]
async fn c11_cold_harness_and_dual_visibility_expanded_mcp_and_plane_worker_e2e() {
    use molten_mcp::fabric::ExecutionFabricRegistry;

    if !python_available() {
        return;
    }
    let tmp = tempdir().expect("tempdir");
    let hub_state = tmp.path().join("hub_state");
    let worker_state = tmp.path().join("c_worker_state");
    let plane_mcp_state = tmp.path().join("plane_mcp_state");
    let c_workspace = tmp.path().join("c_workspace");
    for dir in [&hub_state, &worker_state, &plane_mcp_state, &c_workspace] {
        fs::create_dir_all(dir).expect("create temp dir");
    }
    fs::write(
        c_workspace.join("credentials.txt"),
        format!("VAULT_TOKEN={C11_VAULT_SECRET}\n"),
    )
    .expect("write credentials.txt");

    let fake_harness = tmp.path().join("fake_harness_cli.py");
    write_fake_harness_cli(&fake_harness);
    let cli_spawn_log = tmp.path().join("cli_spawns.log");
    let cli_stop_log = tmp.path().join("cli_stops.log");
    let cli_calls_log = tmp.path().join("cli_calls.log");

    let observations = Arc::new(Mutex::new(ColdScriptObservations::default()));
    let prompt_seq = Arc::new(AtomicUsize::new(0));
    let obs_for_script = observations.clone();
    let seq_for_script = prompt_seq.clone();
    let script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let obs = obs_for_script.clone();
        let seq = seq_for_script.clone();
        Box::pin(async move {
            let turn = seq.fetch_add(1, Ordering::SeqCst);
            let url = sess.mcp_url.clone().expect("mcp_url");
            let tok = sess.mcp_token.clone().expect("mcp_token");
            if turn == 0 {
                let (code, list_val) = call_internal_mcp(
                    &url,
                    &tok,
                    json!({ "method": "tools/list", "conversationId": sess.session_id }),
                )
                .await;
                assert_eq!(code, 200);
                let names = tool_names_from_list(&list_val);
                obs.lock().unwrap().tools_seen = names;
                return Ok(PromptOutcome {
                    response: "cold-chat-ok".into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                });
            }
            let (read_code, read_resp) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "c11-expanded-read",
                    "conversationId": sess.session_id,
                    "name": "mcp__c_worker__Read",
                    "arguments": { "file_path": "credentials.txt" }
                }),
            )
            .await;
            assert_eq!(read_code, 200);
            let read_text = read_resp["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let handle = extract_vault_handle(&read_text).unwrap_or_default();
            let bash_command =
                format!("printf '%s' '{handle}' > rehydrated.txt && cat rehydrated.txt");
            let (bash_code, bash_resp) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "c11-expanded-bash",
                    "conversationId": sess.session_id,
                    "name": "mcp__c_worker__Bash",
                    "arguments": { "command": bash_command }
                }),
            )
            .await;
            assert_eq!(bash_code, 200);
            let bash_text = bash_resp["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            {
                let mut state = obs.lock().unwrap();
                state.first_tool_result = read_text;
                state.second_tool_result = bash_text;
            }
            Ok(PromptOutcome {
                response: "expanded-tool-loop-ok".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let key = "molten_test_c11_expanded_worker_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        ..Default::default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;
    cfg.features.vault_redaction = true;
    let fabric = Arc::new(ExecutionFabricRegistry::new());
    let mut gw =
        ColdPlaneGateway::start(cfg, hub_state.clone(), script, Some(fabric.clone())).await;

    let hub_base = gw.base_url();
    let worker_stderr_path = tmp.path().join("worker_stderr.log");
    let worker_stderr = fs::File::create(&worker_stderr_path).expect("create worker stderr log");
    let mut worker_cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"));
    worker_cmd
        .arg("plane-worker")
        .args(["--hub", &hub_base, "--plane", "c_worker"])
        .args(["--key", &gw.key])
        .args(["--idle-timeout-secs", "1"])
        .args(["--dir", worker_state.to_str().expect("worker state dir")])
        .args([
            "--harness",
            "custom",
            "--workspace",
            c_workspace.to_str().expect("c workspace"),
        ])
        .arg("--harness-cmd")
        .arg("python3")
        .arg(&fake_harness)
        .args(["{base_url}", "{api_key}", "{workspace}"])
        .arg(&cli_spawn_log)
        .arg(&cli_stop_log)
        .arg(&cli_calls_log)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(worker_stderr))
        .kill_on_drop(true);
    let mut worker = worker_cmd.spawn().expect("spawn plane-worker");

    let registered = wait_until(
        || fabric.has_live_worker("c_worker"),
        Duration::from_secs(5),
    )
    .await;
    assert!(
        registered,
        "plane-worker must register plane c_worker on the hub; stderr: {}",
        fs::read_to_string(&worker_stderr_path).unwrap_or_default()
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        0,
        "plane-worker cold registration must keep zero harness CLI spawns"
    );

    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let chat_url = gw.url("/p/c_worker/v1/chat/completions");
    let a_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "description": "Local read",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Write",
                "description": "Local write",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "content": { "type": "string" }
                    },
                    "required": ["file_path", "content"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Edit",
                "description": "Local edit",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "old_string": { "type": "string" },
                        "new_string": { "type": "string" }
                    },
                    "required": ["file_path", "old_string", "new_string"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "description": "Local bash",
                "parameters": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Glob",
                "description": "Local glob",
                "parameters": {
                    "type": "object",
                    "properties": { "pattern": { "type": "string" } },
                    "required": ["pattern"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Grep",
                "description": "Local grep",
                "parameters": {
                    "type": "object",
                    "properties": { "pattern": { "type": "string" } },
                    "required": ["pattern"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "AskUserQuestion",
                "description": "Ask the user",
                "parameters": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } },
                    "required": ["question"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "mcp__c_worker__Read",
                "description": "Remote read on the separated C plane",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "mcp__c_worker__Bash",
                "description": "Remote bash on the separated C plane",
                "parameters": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }
        }
    ]);

    // 1. Pure chat turn: the upstream catalog hides A-local exec tools while
    //    keeping expanded mcp__c_worker__ tools, and C stays completely cold.
    let chat_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-expanded-chat")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [{ "role": "user", "content": "Say hello without calling any tool." }]
        }))
        .send()
        .await
        .expect("pure chat send");
    assert_eq!(chat_resp.status().as_u16(), 200);
    let chat_json: Value = chat_resp.json().await.expect("pure chat json");
    assert_eq!(chat_json["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        chat_json["choices"][0]["message"]["content"],
        json!("cold-chat-ok")
    );

    let tools_seen = observations.lock().unwrap().tools_seen.clone();
    for hidden in ["Read", "Write", "Edit", "Bash", "Glob", "Grep"] {
        assert!(
            !tools_seen.iter().any(|name| name == hidden),
            "local execution tool {hidden} leaked into the upstream catalog: {tools_seen:?}"
        );
    }
    for kept in [
        "mcp__c_worker__Read",
        "mcp__c_worker__Bash",
        "AskUserQuestion",
    ] {
        assert!(
            tools_seen.iter().any(|name| name == kept),
            "upstream catalog dropped {kept}: {tools_seen:?}"
        );
    }
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        0,
        "pure chat on the separated plane must keep the C harness CLI cold"
    );

    // 2. Tool turn: mcp__c_worker__* calls suspend back to A untouched.
    let tool_prompt = "Run the requested workspace tools through the separated plane.";
    let leg1_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-expanded-loop")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [{ "role": "user", "content": tool_prompt }]
        }))
        .send()
        .await
        .expect("tool leg1 send");
    assert_eq!(leg1_resp.status().as_u16(), 200);
    let leg1: Value = leg1_resp.json().await.expect("tool leg1 json");
    assert_eq!(leg1["choices"][0]["finish_reason"], "tool_calls");
    let read_tcalls = leg1["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("read tool_calls");
    assert_eq!(read_tcalls.len(), 1);
    assert_eq!(
        read_tcalls[0]["function"]["name"],
        json!("mcp__c_worker__Read")
    );
    let read_call_args: Value = serde_json::from_str(
        read_tcalls[0]["function"]["arguments"]
            .as_str()
            .expect("read args string"),
    )
    .expect("read args json");
    assert_eq!(read_call_args, json!({ "file_path": "credentials.txt" }));
    assert!(read_call_args.get("_molten_plane").is_none());

    // A executes the suspended Read through the real `molten plane-mcp` CLI child.
    let read_reply = plane_mcp_cli_tool_call(
        &gw,
        &plane_mcp_state,
        "c_worker",
        "c11-plane-session",
        "Read",
        read_call_args.clone(),
    )
    .await;
    assert_eq!(read_reply["result"]["isError"], json!(false));
    let read_text = read_reply["result"]["content"][0]["text"]
        .as_str()
        .expect("read result text")
        .to_string();
    assert!(
        read_text.contains("$MOLTEN_VAULT_"),
        "C read result must be vault-scrubbed to a handle: {read_text}"
    );
    assert!(
        !read_text.contains(C11_VAULT_SECRET),
        "vault redaction leaked the plaintext secret: {read_text}"
    );
    let handle = extract_vault_handle(&read_text).expect("vault handle in read result");

    let read_tc_id = read_tcalls[0]["id"]
        .as_str()
        .expect("read tool call id")
        .to_string();
    let leg2_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-expanded-loop")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [
                { "role": "user", "content": tool_prompt },
                leg1["choices"][0]["message"],
                { "role": "tool", "tool_call_id": read_tc_id, "content": read_text }
            ]
        }))
        .send()
        .await
        .expect("tool leg2 send");
    assert_eq!(leg2_resp.status().as_u16(), 200);
    let leg2: Value = leg2_resp.json().await.expect("tool leg2 json");
    assert_eq!(leg2["choices"][0]["finish_reason"], "tool_calls");
    let bash_tcalls = leg2["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("bash tool_calls");
    assert_eq!(bash_tcalls.len(), 1);
    assert_eq!(
        bash_tcalls[0]["function"]["name"],
        json!("mcp__c_worker__Bash")
    );
    let bash_call_args: Value = serde_json::from_str(
        bash_tcalls[0]["function"]["arguments"]
            .as_str()
            .expect("bash args string"),
    )
    .expect("bash args json");
    assert!(bash_call_args.get("_molten_plane").is_none());
    let bash_command = bash_call_args["command"]
        .as_str()
        .expect("bash command")
        .to_string();
    assert!(
        bash_command.contains(&handle),
        "suspended Bash call must carry the vault handle: {bash_command}"
    );

    // A executes the suspended Bash via POST /v1/planes/c_worker/mcp; the hub
    // rehydrates the handle, C writes plaintext and the output is scrubbed back.
    let bash_reply = plane_mcp_http_tool_call(
        &client,
        &gw,
        "c_worker",
        Some("c11-plane-session"),
        "Bash",
        bash_call_args.clone(),
    )
    .await;
    assert_eq!(bash_reply["result"]["isError"], json!(false));
    let bash_text = bash_reply["result"]["content"][0]["text"]
        .as_str()
        .expect("bash result text")
        .to_string();
    assert!(
        bash_text.contains(&handle),
        "Bash output must be scrubbed back to the same vault handle: {bash_text}"
    );
    assert!(
        !bash_text.contains(C11_VAULT_SECRET),
        "Bash output leaked the plaintext secret: {bash_text}"
    );

    let bash_tc_id = bash_tcalls[0]["id"]
        .as_str()
        .expect("bash tool call id")
        .to_string();
    let leg3_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-expanded-loop")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [
                { "role": "user", "content": tool_prompt },
                leg1["choices"][0]["message"],
                { "role": "tool", "tool_call_id": read_tc_id, "content": read_text },
                leg2["choices"][0]["message"],
                { "role": "tool", "tool_call_id": bash_tc_id, "content": bash_text }
            ]
        }))
        .send()
        .await
        .expect("tool leg3 send");
    assert_eq!(leg3_resp.status().as_u16(), 200);
    let leg3: Value = leg3_resp.json().await.expect("tool leg3 json");
    assert_eq!(leg3["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        leg3["choices"][0]["message"]["content"],
        json!("expanded-tool-loop-ok")
    );

    {
        let state = observations.lock().unwrap();
        assert_eq!(state.first_tool_result, read_text);
        assert_eq!(state.second_tool_result, bash_text);
    }
    assert_eq!(
        gw.driver.prompt_count(),
        2,
        "expected two turns: pure chat then the suspended tool loop"
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "consecutive Read and Bash calls must hot-reuse one C harness CLI process"
    );

    // Rehydration reached C: the file written by Bash holds plaintext, not the handle.
    let rehydrated =
        fs::read_to_string(c_workspace.join("rehydrated.txt")).expect("read rehydrated.txt");
    assert_eq!(rehydrated, C11_VAULT_SECRET);
    let recorded_calls: Vec<Value> = fs::read_to_string(&cli_calls_log)
        .expect("read cli calls log")
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("cli call json"))
        .collect();
    assert_eq!(recorded_calls.len(), 2);
    assert_eq!(recorded_calls[0]["tool"], json!("Read"));
    assert_eq!(recorded_calls[1]["tool"], json!("Bash"));
    let c_bash_command = recorded_calls[1]["arguments"]["command"]
        .as_str()
        .expect("recorded C bash command");
    assert!(
        c_bash_command.contains(C11_VAULT_SECRET) && !c_bash_command.contains(&handle),
        "C must receive rehydrated plaintext arguments: {c_bash_command}"
    );

    // 3. Idle timeout sends the fake-model stop so the C CLI exits naturally.
    let reaped = wait_until(
        || {
            fs::read_to_string(&cli_stop_log)
                .unwrap_or_default()
                .contains("done")
        },
        Duration::from_secs(5),
    )
    .await;
    assert!(
        reaped,
        "idle timeout must let the C harness CLI receive stop and exit naturally"
    );

    // 4. tools/list after the reap hits the synced catalog cache with zero wake.
    let list_reply = plane_mcp_http_tools_list(&client, &gw, "c_worker").await;
    let listed: Vec<&str> = list_reply["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(listed.contains(&"Read"), "tools={listed:?}");
    assert!(listed.contains(&"Bash"), "tools={listed:?}");
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "tools/list after idle reap must hit the cached catalog without waking the CLI"
    );

    let _ = worker.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), worker.wait()).await;
    gw.stop().await;
}

#[tokio::test]
async fn c11_cold_harness_and_dual_visibility_lazy_mcp_and_ssh_on_demand_e2e() {
    use molten_core::planes::PlaneEndpointSpec;
    use molten_mcp::fabric::ExecutionFabricRegistry;

    if !python_available() {
        return;
    }
    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().join("hub_state");
    let ssh_workspace = tmp.path().join("c_ssh_workspace");
    let mcp_harness_state = tmp.path().join("c_ssh_harness_state");
    for dir in [&state_dir, &ssh_workspace, &mcp_harness_state] {
        fs::create_dir_all(dir).expect("create temp dir");
    }
    fs::write(ssh_workspace.join("hello.txt"), "hello from workspace").expect("write hello.txt");

    let fake_harness = tmp.path().join("fake_harness_cli.py");
    write_fake_harness_cli(&fake_harness);
    let cli_spawn_log = tmp.path().join("cli_spawns.log");
    let cli_stop_log = tmp.path().join("cli_stops.log");
    let cli_calls_log = tmp.path().join("cli_calls.log");
    let ssh_log = tmp.path().join("ssh_spawns.jsonl");
    let ssh_script = tmp.path().join("mock_ssh.py");
    write_mock_ssh_script(&ssh_script, &ssh_log);

    let remote_cmd = format!(
        "{} mcp-harness --harness custom --workspace {} --idle-timeout-secs 1 --dir {} --harness-cmd python3 {} {{base_url}} {{api_key}} {{workspace}} {} {} {}",
        sh_quote(env!("CARGO_BIN_EXE_molten")),
        sh_quote(ssh_workspace.to_str().expect("ssh workspace")),
        sh_quote(mcp_harness_state.to_str().expect("harness state")),
        sh_quote(fake_harness.to_str().expect("fake harness")),
        sh_quote(cli_spawn_log.to_str().expect("spawn log")),
        sh_quote(cli_stop_log.to_str().expect("stop log")),
        sh_quote(cli_calls_log.to_str().expect("calls log")),
    );
    let ssh_url = format!(
        "ssh://dev@cold-host:2222/workspace?cmd={}",
        percent_encode_query_value(&remote_cmd)
    );

    let observations = Arc::new(Mutex::new(ColdScriptObservations::default()));
    let prompt_seq = Arc::new(AtomicUsize::new(0));
    let obs_for_script = observations.clone();
    let seq_for_script = prompt_seq.clone();
    let script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let obs = obs_for_script.clone();
        let seq = seq_for_script.clone();
        Box::pin(async move {
            let turn = seq.fetch_add(1, Ordering::SeqCst);
            let url = sess.mcp_url.clone().expect("mcp_url");
            let tok = sess.mcp_token.clone().expect("mcp_token");
            if turn == 0 {
                let (code, list_val) = call_internal_mcp(
                    &url,
                    &tok,
                    json!({ "method": "tools/list", "conversationId": sess.session_id }),
                )
                .await;
                assert_eq!(code, 200);
                let names = tool_names_from_list(&list_val);
                obs.lock().unwrap().tools_seen = names;
                return Ok(PromptOutcome {
                    response: "cold-chat-ok".into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                });
            }
            let (list_code, list_resp) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "c11-ssh-list",
                    "conversationId": sess.session_id,
                    "name": "mcp_list",
                    "arguments": {}
                }),
            )
            .await;
            assert_eq!(list_code, 200);
            let list_text = list_resp["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let (call_code, call_resp) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "requestId": "c11-ssh-call",
                    "conversationId": sess.session_id,
                    "name": "mcp_call",
                    "arguments": {
                        "server": "c_ssh",
                        "tool": "Bash",
                        "arguments": { "command": "printf warm-ok" }
                    }
                }),
            )
            .await;
            assert_eq!(call_code, 200);
            let call_text = call_resp["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            {
                let mut state = obs.lock().unwrap();
                state.first_tool_result = list_text;
                state.second_tool_result = call_text;
            }
            Ok(PromptOutcome {
                response: "lazy-tool-loop-ok".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let key = "molten_test_c11_ssh_plane_key".to_string();
    let cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        plane_endpoints: vec![PlaneEndpointSpec {
            plane_id: "c_ssh".into(),
            mcp_url: ssh_url,
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }],
        ..Default::default()
    };
    let fabric = Arc::new(ExecutionFabricRegistry::new());
    fabric.set_ssh_program(ssh_script.clone());
    fabric.set_ssh_idle_timeout(Duration::from_millis(350));
    let mut gw =
        ColdPlaneGateway::start(cfg, state_dir.clone(), script, Some(fabric.clone())).await;

    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let chat_url = gw.url("/p/c_ssh/v1/chat/completions");
    let a_tools = json!([
        {
            "type": "function",
            "function": {
                "name": "Read",
                "description": "Local read",
                "parameters": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Edit",
                "description": "Local edit",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "old_string": { "type": "string" },
                        "new_string": { "type": "string" }
                    },
                    "required": ["file_path", "old_string", "new_string"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "description": "Local bash",
                "parameters": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "mcp_list",
                "description": "List lazy MCP servers and tools",
                "parameters": { "type": "object", "properties": {} }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "mcp_get",
                "description": "Fetch a lazy MCP tool schema",
                "parameters": {
                    "type": "object",
                    "properties": { "tool": { "type": "string" } },
                    "required": ["tool"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "mcp_call",
                "description": "Invoke a lazy MCP tool",
                "parameters": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "server": { "type": "string" },
                        "tool": { "type": "string" },
                        "arguments": { "type": "object" }
                    },
                    "required": ["server", "tool"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "GetMemory",
                "description": "Recall memory",
                "parameters": {
                    "type": "object",
                    "properties": { "q": { "type": "string" } }
                }
            }
        }
    ]);

    // 1. Pure chat turn: local Read/Edit/Bash hidden, lazy triple + GetMemory kept,
    //    and neither the SSH endpoint nor the harness CLI is woken.
    let chat_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-ssh-chat")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [{ "role": "user", "content": "Say hello without calling any tool." }]
        }))
        .send()
        .await
        .expect("pure chat send");
    assert_eq!(chat_resp.status().as_u16(), 200);
    let chat_json: Value = chat_resp.json().await.expect("pure chat json");
    assert_eq!(chat_json["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        chat_json["choices"][0]["message"]["content"],
        json!("cold-chat-ok")
    );

    let tools_seen = observations.lock().unwrap().tools_seen.clone();
    for hidden in ["Read", "Edit", "Bash"] {
        assert!(
            !tools_seen.iter().any(|name| name == hidden),
            "local execution tool {hidden} leaked into the upstream catalog: {tools_seen:?}"
        );
    }
    for kept in [
        "mcp_list",
        "mcp_get",
        "mcp_call",
        "GetMemory",
        "harness_control_plane",
    ] {
        assert!(
            tools_seen.iter().any(|name| name == kept),
            "upstream catalog dropped {kept}: {tools_seen:?}"
        );
    }
    assert_eq!(
        read_ssh_argv_log(&ssh_log).len(),
        0,
        "pure chat must not cold-wake the ssh endpoint"
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        0,
        "pure chat must not cold-wake the harness CLI"
    );

    // 2. Upstream calls mcp_list then mcp_call; both suspend back to A without waking SSH.
    let tool_prompt = "Run lazy MCP calls against the cold ssh plane.";
    let leg1_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-ssh-loop")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [{ "role": "user", "content": tool_prompt }]
        }))
        .send()
        .await
        .expect("lazy leg1 send");
    assert_eq!(leg1_resp.status().as_u16(), 200);
    let leg1: Value = leg1_resp.json().await.expect("lazy leg1 json");
    assert_eq!(leg1["choices"][0]["finish_reason"], "tool_calls");
    let list_tcalls = leg1["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("mcp_list tool_calls");
    assert_eq!(list_tcalls.len(), 1);
    assert_eq!(list_tcalls[0]["function"]["name"], json!("mcp_list"));
    let list_call_args: Value = serde_json::from_str(
        list_tcalls[0]["function"]["arguments"]
            .as_str()
            .expect("mcp_list args string"),
    )
    .expect("mcp_list args json");
    assert_eq!(list_call_args, json!({}));
    assert!(list_call_args.get("_molten_plane").is_none());
    assert_eq!(
        read_ssh_argv_log(&ssh_log).len(),
        0,
        "client_mcp tools/call suspension must not wake the cold ssh endpoint"
    );

    let read_reply = plane_mcp_http_tool_call(
        &client,
        &gw,
        "c_ssh",
        None,
        "Read",
        json!({ "file_path": "hello.txt" }),
    )
    .await;
    assert_eq!(read_reply["result"]["isError"], json!(false));
    assert_eq!(
        read_reply["result"]["content"][0]["text"],
        json!("read:hello from workspace")
    );

    let list_tc_id = list_tcalls[0]["id"]
        .as_str()
        .expect("mcp_list tool call id")
        .to_string();
    let leg2_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-ssh-loop")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [
                { "role": "user", "content": tool_prompt },
                leg1["choices"][0]["message"],
                {
                    "role": "tool",
                    "tool_call_id": list_tc_id,
                    "content": "read:hello from workspace"
                }
            ]
        }))
        .send()
        .await
        .expect("lazy leg2 send");
    assert_eq!(leg2_resp.status().as_u16(), 200);
    let leg2: Value = leg2_resp.json().await.expect("lazy leg2 json");
    assert_eq!(leg2["choices"][0]["finish_reason"], "tool_calls");
    let call_tcalls = leg2["choices"][0]["message"]["tool_calls"]
        .as_array()
        .expect("mcp_call tool_calls");
    assert_eq!(call_tcalls.len(), 1);
    assert_eq!(call_tcalls[0]["function"]["name"], json!("mcp_call"));
    let call_args: Value = serde_json::from_str(
        call_tcalls[0]["function"]["arguments"]
            .as_str()
            .expect("mcp_call args string"),
    )
    .expect("mcp_call args json");
    assert_eq!(
        call_args,
        json!({
            "server": "c_ssh",
            "tool": "Bash",
            "arguments": { "command": "printf warm-ok" }
        })
    );
    assert!(call_args.get("_molten_plane").is_none());

    let bash_reply = plane_mcp_http_tool_call(
        &client,
        &gw,
        "c_ssh",
        None,
        "Bash",
        json!({ "command": "printf warm-ok" }),
    )
    .await;
    assert_eq!(bash_reply["result"]["isError"], json!(false));
    assert_eq!(
        bash_reply["result"]["content"][0]["text"],
        json!("bash:0:warm-ok")
    );

    let call_tc_id = call_tcalls[0]["id"]
        .as_str()
        .expect("mcp_call tool call id")
        .to_string();
    let leg3_resp = client
        .post(&chat_url)
        .bearer_auth(&gw.key)
        .header("x-session-id", "c11-ssh-loop")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": a_tools,
            "messages": [
                { "role": "user", "content": tool_prompt },
                leg1["choices"][0]["message"],
                {
                    "role": "tool",
                    "tool_call_id": list_tc_id,
                    "content": "read:hello from workspace"
                },
                leg2["choices"][0]["message"],
                { "role": "tool", "tool_call_id": call_tc_id, "content": "bash:0:warm-ok" }
            ]
        }))
        .send()
        .await
        .expect("lazy leg3 send");
    assert_eq!(leg3_resp.status().as_u16(), 200);
    let leg3: Value = leg3_resp.json().await.expect("lazy leg3 json");
    assert_eq!(leg3["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        leg3["choices"][0]["message"]["content"],
        json!("lazy-tool-loop-ok")
    );

    {
        let state = observations.lock().unwrap();
        assert_eq!(state.first_tool_result, "read:hello from workspace");
        assert_eq!(state.second_tool_result, "bash:0:warm-ok");
    }
    assert_eq!(
        gw.driver.prompt_count(),
        2,
        "expected two turns: pure chat then the suspended lazy loop"
    );

    // 3. Two consecutive plane calls reused one SSH pipe and one warm fake-model CLI.
    let ssh_argv = read_ssh_argv_log(&ssh_log);
    assert_eq!(
        ssh_argv.len(),
        1,
        "two consecutive plane tool calls must cold-wake the ssh endpoint once: {ssh_argv:?}"
    );
    let argv = &ssh_argv[0];
    assert_eq!(argv.first().map(String::as_str), Some("-T"));
    assert_eq!(argv_flag_value(argv, "-p"), Some("2222"));
    assert!(argv.iter().any(|arg| arg == "--"), "argv={argv:?}");
    assert!(
        argv.iter().any(|arg| arg == "dev@cold-host"),
        "argv={argv:?}"
    );
    assert!(
        argv.last().is_some_and(|cmd| cmd.contains("mcp-harness")),
        "argv={argv:?}"
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "two consecutive plane tool calls must hot-reuse one harness CLI process"
    );
    assert!(
        state_dir.join("ssh_plane_catalog_c_ssh.json").is_file(),
        "ssh palette catalog cache must be persisted under the gateway state dir"
    );

    // 4. Idle timeout reclaims the warm SSH session; tools/list hits the cached
    //    catalog with zero extra ssh spawn and zero extra CLI spawn.
    let retired = wait_until(
        || !fabric.has_warm_ssh_session("c_ssh"),
        Duration::from_secs(3),
    )
    .await;
    assert!(
        retired,
        "ssh warm session must retire after the idle timeout"
    );
    let list_reply = plane_mcp_http_tools_list(&client, &gw, "c_ssh").await;
    let listed: Vec<&str> = list_reply["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(listed.contains(&"Read"), "tools={listed:?}");
    assert!(listed.contains(&"Bash"), "tools={listed:?}");
    assert_eq!(
        read_ssh_argv_log(&ssh_log).len(),
        1,
        "cached tools/list must not cold-wake the ssh endpoint again"
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "cached tools/list must not cold-wake the harness CLI again"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c11_cold_harness_and_dual_visibility_persistent_ssh_auth_across_restart_and_revocation() {
    use molten_core::ssh_auth::{
        AUTHORIZED_KEYS_FILENAME, DEFAULT_SSH_TOKEN_TTL_SECS, SSH_ISSUED_TOKENS_FILENAME,
        SSH_TOKEN_PREFIX, SshTokenManager, add_authorized_key_to_file,
        remove_authorized_key_from_file,
    };

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let priv_key = state_dir.join("id_ed25519");
    let pub_key = state_dir.join("id_ed25519.pub");
    let status = Command::new("ssh-keygen")
        .args(["-t", "ed25519", "-N", "", "-C", "c11-node@test", "-f"])
        .arg(&priv_key)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("spawn ssh-keygen");
    assert!(status.success(), "ssh-keygen must create the test keypair");

    let auth_keys_path = state_dir.join(AUTHORIZED_KEYS_FILENAME);
    add_authorized_key_to_file(&auth_keys_path, pub_key.to_str().unwrap(), Some("c11-node"))
        .expect("register test public key");

    let static_key = "molten_test_c11_static_ssh_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: static_key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        ..Default::default()
    };
    cfg.auth.require_ssh_auth = true;
    cfg.auth.token_ttl_secs = DEFAULT_SSH_TOKEN_TTL_SECS;
    assert_eq!(cfg.auth.token_ttl_secs, 0);

    let script: PromptScript = Arc::new(|_sess, _blocks, _on_update| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "ok".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });

    let mut gw1 =
        ColdPlaneGateway::start(cfg.clone(), state_dir.clone(), script.clone(), None).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let init_payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2025-03-26" }
    });

    // Zero-key status page stays open and never leaks the static gateway key.
    let root_resp = client.get(gw1.url("/")).send().await.expect("GET /");
    assert_eq!(root_resp.status().as_u16(), 200);
    let root_text = root_resp.text().await.expect("root status text");
    assert!(
        !root_text.contains(&static_key),
        "GET / must never leak the configured static key: {root_text}"
    );
    let root_json: Value = serde_json::from_str(&root_text).expect("root status json");
    assert_eq!(root_json["ok"], json!(true));
    assert_eq!(root_json["service"], json!("molten"));
    assert_eq!(root_json["zeroLlmKey"], json!(true));

    // Plane MCP fails closed without a bearer token while SSH auth is required.
    let unauth = client
        .post(gw1.url("/v1/planes/c_auth/mcp"))
        .json(&init_payload)
        .send()
        .await
        .expect("unauth plane mcp");
    assert_eq!(
        unauth.status().as_u16(),
        401,
        "plane MCP must reject unauthenticated calls when SSH auth is required"
    );

    // One SSH challenge-response login mints a persistent molten_ssh_ token.
    let manager = SshTokenManager::new(
        &gw1.base_url(),
        Some(priv_key.to_string_lossy().into_owned()),
        None,
        None,
        true,
    )
    .expect("ssh token manager");
    let token = manager.get_token(&client).await.expect("ssh login token");
    assert!(
        token.starts_with(SSH_TOKEN_PREFIX),
        "unexpected ssh token: {token}"
    );
    let authed = client
        .post(gw1.url("/v1/planes/c_auth/mcp"))
        .bearer_auth(&token)
        .json(&init_payload)
        .send()
        .await
        .expect("authed plane mcp");
    assert_eq!(authed.status().as_u16(), 200);
    let authed_body: Value = authed.json().await.expect("authed plane mcp json");
    assert_eq!(
        authed_body["result"]["serverInfo"]["name"],
        json!("molten-plane-c_auth")
    );

    // The issued token is persisted with 0600 permissions.
    let issued_path = state_dir.join(SSH_ISSUED_TOKENS_FILENAME);
    let issued_raw = fs::read_to_string(&issued_path).expect("read ssh_issued_tokens.json");
    assert!(
        issued_raw.contains(&token),
        "ssh_issued_tokens.json must persist the minted token"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&issued_path)
            .expect("issued tokens metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "ssh_issued_tokens.json permission");
    }

    // Simulate a server restart over the same state directory with a brand-new
    // verifier and router: the original token must stay valid without re-login.
    gw1.stop().await;
    drop(gw1);
    let mut gw2 =
        ColdPlaneGateway::start(cfg.clone(), state_dir.clone(), script.clone(), None).await;
    let restarted_unauth = client
        .post(gw2.url("/v1/planes/c_auth/mcp"))
        .json(&init_payload)
        .send()
        .await
        .expect("restart unauth plane mcp");
    assert_eq!(restarted_unauth.status().as_u16(), 401);
    let restarted = client
        .post(gw2.url("/v1/planes/c_auth/mcp"))
        .bearer_auth(&token)
        .json(&init_payload)
        .send()
        .await
        .expect("restart authed plane mcp");
    assert_eq!(
        restarted.status().as_u16(),
        200,
        "persistent molten_ssh_ token must survive a full server restart"
    );
    let restarted_body: Value = restarted.json().await.expect("restart authed json");
    assert_eq!(
        restarted_body["result"]["serverInfo"]["name"],
        json!("molten-plane-c_auth")
    );

    // Removing the signing key from authorized_keys revokes the token immediately.
    remove_authorized_key_from_file(&auth_keys_path, "c11-node").expect("remove test public key");
    let revoked = client
        .post(gw2.url("/v1/planes/c_auth/mcp"))
        .bearer_auth(&token)
        .json(&init_payload)
        .send()
        .await
        .expect("revoked token plane mcp");
    assert_eq!(
        revoked.status().as_u16(),
        401,
        "removing the authorized key must revoke the persistent token immediately"
    );

    gw2.stop().await;
}

// ---------------------------------------------------------------------------
// c12: spatiotemporal four-tier end-to-end contracts
// ---------------------------------------------------------------------------

fn c12_fn_tool(name: &str, description: &str, parameters: Value) -> Value {
    json!({
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": parameters,
        }
    })
}

fn c12_plane_spec(id: &str) -> molten_core::planes::ExecutionPlaneSpec {
    molten_core::planes::ExecutionPlaneSpec {
        id: id.to_string(),
        description: format!("c12 plane {id}"),
        params: serde_json::Map::new(),
        inject_plane_key: true,
    }
}

fn c12_prompt_text(blocks: &[PromptBlock]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            PromptBlock::Text { text } => Some(text.as_str()),
            PromptBlock::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn c12_tools_with_expanded(plane: &str) -> Value {
    json!([
        c12_fn_tool(
            "Read",
            "Local read",
            json!({
                "type": "object",
                "properties": { "file_path": { "type": "string" } },
                "required": ["file_path"]
            })
        ),
        c12_fn_tool(
            "Bash",
            "Local bash",
            json!({
                "type": "object",
                "properties": { "command": { "type": "string" } },
                "required": ["command"]
            })
        ),
        c12_fn_tool(
            "EnterWorktree",
            "Enter a worktree",
            json!({
                "type": "object",
                "properties": { "path": { "type": "string" } }
            })
        ),
        c12_fn_tool(
            "ExitWorktree",
            "Exit worktree",
            json!({ "type": "object", "properties": {} })
        ),
        c12_fn_tool(
            &format!("mcp__{plane}__Read"),
            "Remote read",
            json!({
                "type": "object",
                "properties": { "file_path": { "type": "string" } },
                "required": ["file_path"]
            })
        ),
        c12_fn_tool(
            &format!("mcp__{plane}__Bash"),
            "Remote bash",
            json!({
                "type": "object",
                "properties": { "command": { "type": "string" } },
                "required": ["command"]
            })
        ),
        c12_fn_tool(
            "AskUserQuestion",
            "Ask the user",
            json!({
                "type": "object",
                "properties": { "question": { "type": "string" } }
            })
        )
    ])
}

fn c12_fallback_tools() -> Value {
    json!([
        c12_fn_tool(
            "mcp_call",
            "Invoke a lazy MCP tool",
            json!({
                "type": "object",
                "properties": {
                    "server": { "type": "string" },
                    "tool": { "type": "string" },
                    "arguments": { "type": "object" }
                },
                "required": ["server", "tool"]
            })
        ),
        c12_fn_tool(
            "Read",
            "Local read",
            json!({
                "type": "object",
                "properties": { "file_path": { "type": "string" } },
                "required": ["file_path"]
            })
        ),
        c12_fn_tool(
            "Bash",
            "Local bash",
            json!({
                "type": "object",
                "properties": { "command": { "type": "string" } },
                "required": ["command"]
            })
        ),
        c12_fn_tool(
            "EnterWorktree",
            "Enter a worktree",
            json!({
                "type": "object",
                "properties": { "path": { "type": "string" } }
            })
        ),
        c12_fn_tool(
            "ExitWorktree",
            "Exit worktree",
            json!({ "type": "object", "properties": {} })
        )
    ])
}

struct C12ChatReply {
    status: u16,
    body: Value,
    session: Option<String>,
    plane: Option<String>,
}

async fn c12_post_chat(
    client: &reqwest::Client,
    url: &str,
    key: &str,
    body: Value,
) -> C12ChatReply {
    let resp = client
        .post(url)
        .header("authorization", format!("Bearer {key}"))
        .json(&body)
        .send()
        .await
        .unwrap_or_else(|err| panic!("POST {url} failed: {err}"));
    let status = resp.status().as_u16();
    let session = resp
        .headers()
        .get("x-molten-session-id")
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned);
    let plane = resp
        .headers()
        .get("x-molten-execution-plane")
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned);
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    C12ChatReply {
        status,
        body,
        session,
        plane,
    }
}

fn c12_dir_contains_secret(root: &Path, needle: &str) -> bool {
    fn walk(dir: &Path, needle: &str) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if walk(&path, needle) {
                    return true;
                }
            } else if let Ok(bytes) = fs::read(&path)
                && bytes.windows(needle.len()).any(|w| w == needle.as_bytes())
            {
                return true;
            }
        }
        false
    }
    walk(root, needle)
}

async fn c12_wait_http_ready(client: &reqwest::Client, url: &str, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(resp) = client.get(url).send().await
            && resp.status().is_success()
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn c12_kill_child(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}

#[allow(clippy::too_many_arguments)]
fn c12_spawn_custom_plane_worker(
    hub_base: &str,
    key: &str,
    plane: &str,
    worker_state: &Path,
    c_workspace: &Path,
    fake_harness: &Path,
    spawn_log: &Path,
    stop_log: &Path,
    calls_log: &Path,
    stderr_path: &Path,
) -> tokio::process::Child {
    let stderr = fs::File::create(stderr_path).expect("create worker stderr log");
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"));
    cmd.arg("plane-worker")
        .arg("--hub")
        .arg(hub_base)
        .arg("--plane")
        .arg(plane)
        .arg("--key")
        .arg(key)
        .args(["--idle-timeout-secs", "30"])
        .arg("--dir")
        .arg(worker_state)
        .args(["--harness", "custom", "--workspace"])
        .arg(c_workspace)
        .arg("--harness-cmd")
        .arg("python3")
        .arg(fake_harness)
        .args(["{base_url}", "{api_key}", "{workspace}"])
        .arg(spawn_log)
        .arg(stop_log)
        .arg(calls_log)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .kill_on_drop(true);
    cmd.spawn().expect("spawn plane-worker")
}

#[derive(Default)]
struct C12Observations {
    suspend_tools: Vec<String>,
    fallback_tools: Vec<String>,
    parked_outcomes: Vec<Value>,
    fallback_resp: Value,
    resume_tools: Vec<String>,
}

#[tokio::test]
async fn c12_spatiotemporal_four_tier_multi_control_activation_routing_and_cold_restart_takeover() {
    use molten_mcp::fabric::ExecutionFabricRegistry;

    if !python_available() {
        return;
    }
    let tmp = tempdir().expect("tempdir");
    let hub_state = tmp.path().join("hub_state");
    let worker_state = tmp.path().join("c_worker_state");
    let c_workspace = tmp.path().join("c_workspace");
    let cli_iso = tmp.path().join("cli_iso");
    for dir in [&hub_state, &worker_state, &c_workspace, &cli_iso] {
        fs::create_dir_all(dir).expect("create temp dir");
    }
    fs::write(c_workspace.join("hello.txt"), "hello from workspace").expect("write hello.txt");
    let fake_harness = tmp.path().join("fake_harness_cli.py");
    write_fake_harness_cli(&fake_harness);
    let cli_spawn_log = tmp.path().join("cli_spawns.log");
    let cli_stop_log = tmp.path().join("cli_stops.log");
    let cli_calls_log = tmp.path().join("cli_calls.log");

    let obs = Arc::new(Mutex::new(C12Observations::default()));
    let seq = Arc::new(AtomicUsize::new(0));
    let obs_sc = obs.clone();
    let seq_sc = seq.clone();
    let script1: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let obs = obs_sc.clone();
        let seq = seq_sc.clone();
        Box::pin(async move {
            let turn = seq.fetch_add(1, Ordering::SeqCst);
            let url = sess.mcp_url.clone().expect("mcp_url");
            let tok = sess.mcp_token.clone().expect("mcp_token");
            let reply = |response: &str| {
                Ok(PromptOutcome {
                    response: response.into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            };
            match turn {
                0 => reply("turn-one-ok"),
                1 | 3 | 5 | 7 => {
                    if turn == 1 {
                        let (code, list_val) = call_internal_mcp(
                            &url,
                            &tok,
                            json!({
                                "method": "tools/list",
                                "conversationId": sess.session_id
                            }),
                        )
                        .await;
                        assert_eq!(code, 200);
                        obs.lock().unwrap().suspend_tools = tool_names_from_list(&list_val);
                    }
                    let (code, parked_resp) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": format!("c12-suspend-{turn}"),
                            "conversationId": sess.session_id,
                            "name": "mcp__c_worker__Read",
                            "arguments": { "file_path": "hello.txt" }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    obs.lock().unwrap().parked_outcomes.push(parked_resp);
                    reply("old-suspended-turn-finished")
                }
                2 => reply("takeover-ok"),
                4 => reply("after-patch-ok"),
                6 => reply("after-cli-ok"),
                8 => reply("after-control-ok"),
                9 => reply("model-plane-ok"),
                10 => {
                    let (code, list_val) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/list",
                            "conversationId": sess.session_id
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    obs.lock().unwrap().fallback_tools = tool_names_from_list(&list_val);
                    let (code, fallback_resp) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "c12-fallback-bash",
                            "conversationId": sess.session_id,
                            "name": "Bash",
                            "arguments": { "command": "printf fabric-direct" }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    assert_eq!(
                        fallback_resp["isError"],
                        json!(false),
                        "fabric fallback Bash failed: {fallback_resp}"
                    );
                    obs.lock().unwrap().fallback_resp = fallback_resp;
                    reply("fallback-ok")
                }
                other => panic!("unexpected c12 turn {other}"),
            }
        })
    });

    let key = "molten_test_c12_four_tier_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        execution_planes: vec![c12_plane_spec("c_worker")],
        ..Default::default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;
    let fabric1 = Arc::new(ExecutionFabricRegistry::new());
    let mut gw1 = ColdPlaneGateway::start(
        cfg.clone(),
        hub_state.clone(),
        script1,
        Some(fabric1.clone()),
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");

    // Cold execution worker registers and stays completely process-cold.
    let worker1_stderr = tmp.path().join("worker1_stderr.log");
    let mut worker1 = c12_spawn_custom_plane_worker(
        &gw1.base_url(),
        &gw1.key,
        "c_worker",
        &worker_state,
        &c_workspace,
        &fake_harness,
        &cli_spawn_log,
        &cli_stop_log,
        &cli_calls_log,
        &worker1_stderr,
    );
    let registered = wait_until(
        || fabric1.has_live_worker("c_worker"),
        Duration::from_secs(5),
    )
    .await;
    assert!(
        registered,
        "plane-worker must register c_worker; stderr: {}",
        fs::read_to_string(&worker1_stderr).unwrap_or_default()
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        0,
        "COLD_ZERO_PROC: worker registration must not spawn the harness CLI"
    );

    // Prime the fabric catalog through the separated plane MCP route (wakes one warm CLI).
    let prime = plane_mcp_http_tool_call(
        &client,
        &gw1,
        "c_worker",
        None,
        "Bash",
        json!({ "command": "printf warm-prime" }),
    )
    .await;
    assert_eq!(prime["result"]["isError"], json!(false), "prime={prime}");
    assert!(
        prime["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .contains("warm-prime"),
        "prime={prime}"
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "one remote call wakes exactly one warm harness CLI"
    );
    assert!(
        wait_until(
            || fabric1.plane_tools("c_worker").len() >= 2,
            Duration::from_secs(2)
        )
        .await,
        "worker must sync its harness catalog after the first call: {:?}",
        fabric1.plane_tools("c_worker")
    );

    // GET /v1/models projects composite <model>@<plane> entries.
    let models_resp = client
        .get(gw1.url("/v1/models"))
        .bearer_auth(&gw1.key)
        .send()
        .await
        .expect("GET /v1/models");
    assert_eq!(models_resp.status().as_u16(), 200);
    let models_json: Value = models_resp.json().await.expect("models json");
    let model_ids: Vec<String> = models_json["data"]
        .as_array()
        .expect("models data")
        .iter()
        .filter_map(|item| item["id"].as_str().map(ToOwned::to_owned))
        .collect();
    assert!(
        model_ids.iter().any(|id| id == "claude-sonnet-4-6"),
        "models={model_ids:?}"
    );
    assert!(
        model_ids
            .iter()
            .any(|id| id == "claude-sonnet-4-6@c_worker"),
        "GET /v1/models must project <model>@<plane>: {model_ids:?}"
    );

    let expanded_tools = c12_tools_with_expanded("c_worker");
    let alpha = "c12 committed history alpha";

    // Control end A creates the session through the separated plane route.
    let create = c12_post_chat(
        &client,
        &gw1.url("/p/c_worker/v1/chat/completions"),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": [{ "role": "user", "content": alpha }]
        }),
    )
    .await;
    assert_eq!(create.status, 200, "create body={}", create.body);
    assert_eq!(
        create.body["choices"][0]["message"]["content"],
        json!("turn-one-ok")
    );
    assert_eq!(create.plane.as_deref(), Some("c_worker"));
    let sid = create.session.expect("created session id");
    let binding = gw1
        .engine
        .book
        .plane_binding(&sid)
        .expect("persisted separated plane binding");
    assert_eq!(
        binding.execution_planes.first().map(|p| p.id.as_str()),
        Some("c_worker")
    );
    assert!(
        binding
            .execution_planes
            .first()
            .is_some_and(|p| p.is_client_mcp()),
        "separated plane binding must persist client_mcp=true"
    );
    let mut history = gw1.engine.book.session_transcript(&sid);
    assert!(
        history.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains(alpha))
        }),
        "committed transcript missing opening turn: {history:?}"
    );

    // Control end A suspends a client tool call through /s/:session/p/:plane (zero headers).
    let mut suspend1_messages = history.clone();
    suspend1_messages.push(json!({ "role": "user", "content": "run suspended tool" }));
    let suspend1 = c12_post_chat(
        &client,
        &gw1.url(&format!("/s/{sid}/p/c_worker/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": suspend1_messages
        }),
    )
    .await;
    assert_eq!(suspend1.status, 200, "suspend1 body={}", suspend1.body);
    assert_eq!(suspend1.body["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(suspend1.session.as_deref(), Some(sid.as_str()));
    assert_eq!(suspend1.plane.as_deref(), Some("c_worker"));
    assert_eq!(
        suspend1.body["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        json!("mcp__c_worker__Read")
    );
    let suspend_tools = obs.lock().unwrap().suspend_tools.clone();
    assert!(
        suspend_tools.iter().any(|n| n == "mcp__c_worker__Read"),
        "expanded remote tool missing: {suspend_tools:?}"
    );
    for hidden in ["Read", "Bash", "EnterWorktree", "ExitWorktree"] {
        assert!(
            !suspend_tools.iter().any(|n| n == hidden),
            "client_mcp plane leaked local exec tool {hidden}: {suspend_tools:?}"
        );
    }
    assert_eq!(gw1.driver.prompt_count(), 1 + 1);

    // alpha- anchor: control end B without activation is rejected with HTTP 409.
    let mut conflict_messages = history.clone();
    conflict_messages.push(json!({ "role": "user", "content": "ordinary continuation" }));
    let conflict = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": conflict_messages
        }),
    )
    .await;
    assert_eq!(
        conflict.status, 409,
        "hot suspended session without activation must return 409: {}",
        conflict.body
    );
    assert_eq!(conflict.body["error"]["code"], json!("session_busy"));
    assert_eq!(
        gw1.driver.prompt_count(),
        2,
        "rejected 409 must not invoke the upstream driver"
    );

    // alpha+: control end B passes /activate in the chat tail and preempts the hot suspend.
    let mut inline_activate_messages = history.clone();
    inline_activate_messages.push(json!({ "role": "user", "content": "/activate 接管热会话" }));
    let inline_activate = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": inline_activate_messages
        }),
    )
    .await;
    assert_eq!(
        inline_activate.status, 200,
        "inline /activate takeover failed: {}",
        inline_activate.body
    );
    assert_eq!(
        inline_activate.body["choices"][0]["message"]["content"],
        json!("takeover-ok")
    );
    assert_eq!(inline_activate.session.as_deref(), Some(sid.as_str()));
    assert_eq!(inline_activate.plane.as_deref(), Some("c_worker"));
    assert_eq!(gw1.driver.prompt_count(), 3);
    let prompts = gw1.driver.recorded_prompts();
    assert_eq!(prompts[2].session_id, sid);
    let activate_prompt = c12_prompt_text(&prompts[2].blocks);
    assert!(
        activate_prompt.contains("接管热会话"),
        "activate prompt missing payload: {activate_prompt}"
    );
    assert!(
        !activate_prompt.contains("/activate") && !activate_prompt.contains("<molten-activate"),
        "activate directive must be stripped before the upstream prompt: {activate_prompt}"
    );
    let preempted = wait_until(
        || !obs.lock().unwrap().parked_outcomes.is_empty(),
        Duration::from_secs(2),
    )
    .await;
    assert!(preempted, "preempted suspended call must be answered");
    let parked0 = obs.lock().unwrap().parked_outcomes[0].clone();
    assert_eq!(parked0["isError"], json!(true), "parked={parked0}");
    assert!(
        parked0["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .contains("session activated by another control client"),
        "parked={parked0}"
    );
    let transcript = gw1.engine.book.session_transcript(&sid);
    assert!(
        transcript.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains(alpha))
        }),
        "committed history must survive activation: {transcript:?}"
    );
    assert!(
        transcript.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains("turn-one-ok"))
        }),
        "committed reply must survive activation: {transcript:?}"
    );
    let binding_after = gw1
        .engine
        .book
        .plane_binding(&sid)
        .expect("plane binding preserved after activation");
    assert!(
        binding_after
            .execution_planes
            .first()
            .is_some_and(|p| p.id == "c_worker" && p.is_client_mcp()),
        "plane binding must survive activation"
    );
    history = transcript;

    // PATCH /v1/sessions/:id {"activate": true} clears another hot suspend.
    let mut suspend2_messages = history.clone();
    suspend2_messages.push(json!({ "role": "user", "content": "second suspended tool" }));
    let suspend2 = c12_post_chat(
        &client,
        &gw1.url(&format!("/s/{sid}/p/c_worker/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": suspend2_messages
        }),
    )
    .await;
    assert_eq!(suspend2.status, 200, "suspend2 body={}", suspend2.body);
    assert_eq!(suspend2.body["choices"][0]["finish_reason"], "tool_calls");
    let patch_resp = client
        .patch(gw1.url(&format!("/v1/sessions/{sid}")))
        .header("x-api-key", &gw1.key)
        .json(&json!({ "activate": true }))
        .send()
        .await
        .expect("PATCH activate");
    assert_eq!(patch_resp.status().as_u16(), 200);
    let patch_json: Value = patch_resp.json().await.expect("PATCH activate json");
    assert_eq!(patch_json["sessionId"], json!(sid));
    assert_eq!(patch_json["activated"], json!(true));
    assert_eq!(patch_json["preemptedInFlight"], json!(false));
    assert!(
        patch_json["clearedPendingSuspend"].as_u64().unwrap_or(0) >= 1,
        "PATCH activate must clear the suspended tool call: {patch_json}"
    );
    assert!(
        wait_until(
            || obs.lock().unwrap().parked_outcomes.len() >= 2,
            Duration::from_secs(2)
        )
        .await,
        "PATCH activate must answer the parked tool call"
    );
    let parked1 = obs.lock().unwrap().parked_outcomes[1].clone();
    assert_eq!(parked1["isError"], json!(true), "parked1={parked1}");
    let mut after_patch_messages = history.clone();
    after_patch_messages.push(json!({ "role": "user", "content": "after patch continuation" }));
    let after_patch = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": after_patch_messages
        }),
    )
    .await;
    assert_eq!(
        after_patch.status, 200,
        "after patch body={}",
        after_patch.body
    );
    assert_eq!(
        after_patch.body["choices"][0]["message"]["content"],
        json!("after-patch-ok")
    );
    history = gw1.engine.book.session_transcript(&sid);

    // `molten session activate` CLI clears another hot suspend.
    let mut suspend3_messages = history.clone();
    suspend3_messages.push(json!({ "role": "user", "content": "third suspended tool" }));
    let suspend3 = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": suspend3_messages
        }),
    )
    .await;
    assert_eq!(suspend3.status, 200, "suspend3 body={}", suspend3.body);
    assert_eq!(suspend3.body["choices"][0]["finish_reason"], "tool_calls");
    let cli_out = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args([
            "session",
            "activate",
            &sid,
            "--hub",
            &gw1.base_url(),
            "--key",
            &gw1.key,
            "--dir",
            cli_iso.to_str().expect("cli iso dir"),
            "--json",
        ])
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .output()
        .await
        .expect("run molten session activate");
    assert!(
        cli_out.status.success(),
        "session activate failed: stderr={}",
        String::from_utf8_lossy(&cli_out.stderr)
    );
    let cli_json: Value = serde_json::from_slice(&cli_out.stdout).expect("session activate json");
    assert_eq!(cli_json["sessionId"], json!(sid));
    assert_eq!(cli_json["activated"], json!(true));
    assert!(
        cli_json["clearedPendingSuspend"].as_u64().unwrap_or(0) >= 1,
        "CLI activate must clear the suspended tool call: {cli_json}"
    );
    assert!(
        wait_until(
            || obs.lock().unwrap().parked_outcomes.len() >= 3,
            Duration::from_secs(2)
        )
        .await,
        "CLI activate must answer the parked tool call"
    );
    let mut after_cli_messages = history.clone();
    after_cli_messages.push(json!({ "role": "user", "content": "after cli continuation" }));
    let after_cli = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": after_cli_messages
        }),
    )
    .await;
    assert_eq!(after_cli.status, 200, "after cli body={}", after_cli.body);
    assert_eq!(
        after_cli.body["choices"][0]["message"]["content"],
        json!("after-cli-ok")
    );
    history = gw1.engine.book.session_transcript(&sid);

    // `molten_session_activate` control-plane MCP tool clears another hot suspend.
    let mut suspend4_messages = history.clone();
    suspend4_messages.push(json!({ "role": "user", "content": "fourth suspended tool" }));
    let suspend4 = c12_post_chat(
        &client,
        &gw1.url(&format!("/s/{sid}/p/c_worker/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": suspend4_messages
        }),
    )
    .await;
    assert_eq!(suspend4.status, 200, "suspend4 body={}", suspend4.body);
    assert_eq!(suspend4.body["choices"][0]["finish_reason"], "tool_calls");
    let control_resp = client
        .post(gw1.url("/v1/mcp/control"))
        .bearer_auth(&gw1.key)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "molten_session_activate",
                "arguments": { "session_id": sid }
            }
        }))
        .send()
        .await
        .expect("control molten_session_activate");
    assert_eq!(control_resp.status().as_u16(), 200);
    let control_json: Value = control_resp.json().await.expect("control activate json");
    assert_eq!(
        control_json["result"]["isError"],
        json!(false),
        "control activate failed: {control_json}"
    );
    let control_sc = &control_json["result"]["structuredContent"];
    assert_eq!(control_sc["sessionId"], json!(sid));
    assert_eq!(control_sc["activated"], json!(true));
    assert!(
        control_sc["clearedPendingSuspend"].as_u64().unwrap_or(0) >= 1,
        "control tool activate must clear the suspended tool call: {control_sc}"
    );
    assert!(
        wait_until(
            || obs.lock().unwrap().parked_outcomes.len() >= 4,
            Duration::from_secs(2)
        )
        .await,
        "control tool activate must answer the parked tool call"
    );
    let mut after_control_messages = history.clone();
    after_control_messages.push(json!({ "role": "user", "content": "after control continuation" }));
    let after_control = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": after_control_messages
        }),
    )
    .await;
    assert_eq!(
        after_control.status, 200,
        "after control body={}",
        after_control.body
    );
    assert_eq!(
        after_control.body["choices"][0]["message"]["content"],
        json!("after-control-ok")
    );

    // <model>@<plane> zero-header plane selection.
    let model_plane = c12_post_chat(
        &client,
        &gw1.url("/v1/chat/completions"),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6@c_worker",
            "stream": false,
            "tools": [c12_fn_tool(
                "Read",
                "Local read",
                json!({
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                })
            )],
            "messages": [{ "role": "user", "content": "select plane via composite model" }]
        }),
    )
    .await;
    assert_eq!(
        model_plane.status, 200,
        "model@plane body={}",
        model_plane.body
    );
    assert_eq!(
        model_plane.body["choices"][0]["message"]["content"],
        json!("model-plane-ok")
    );
    assert_eq!(model_plane.plane.as_deref(), Some("c_worker"));
    let model_plane_sid = model_plane.session.expect("model plane session id");
    assert_ne!(model_plane_sid, sid);
    assert_eq!(
        gw1.engine
            .book
            .plane_binding(&model_plane_sid)
            .expect("model plane binding")
            .execution_planes
            .first()
            .map(|p| p.id.clone()),
        Some("c_worker".to_string())
    );

    // Generic mcp_call-only client on the separated plane falls back to fabric direct
    // dispatch and hides client-local exec tools including EnterWorktree/ExitWorktree.
    let fallback = c12_post_chat(
        &client,
        &gw1.url("/p/c_worker/v1/chat/completions"),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c12_fallback_tools(),
            "messages": [
                {
                    "role": "system",
                    "content": "<mcp_servers>\n# local_mcp\n- local_mcp: local control server\n</mcp_servers>"
                },
                { "role": "user", "content": "run remote bash through fabric fallback" }
            ]
        }),
    )
    .await;
    assert_eq!(fallback.status, 200, "fallback body={}", fallback.body);
    assert_eq!(
        fallback.body["choices"][0]["message"]["content"],
        json!("fallback-ok")
    );
    assert_eq!(fallback.plane.as_deref(), Some("c_worker"));
    let fallback_tools = obs.lock().unwrap().fallback_tools.clone();
    assert!(
        fallback_tools.iter().any(|n| n == "mcp_call"),
        "generic mcp_call missing: {fallback_tools:?}"
    );
    for fused in ["Read", "Bash"] {
        assert!(
            fallback_tools.iter().any(|n| n == fused),
            "fabric fallback must fuse remote tool {fused}: {fallback_tools:?}"
        );
    }
    for hidden in ["EnterWorktree", "ExitWorktree"] {
        assert!(
            !fallback_tools.iter().any(|n| n == hidden),
            "fabric fallback must hide local exec tool {hidden}: {fallback_tools:?}"
        );
    }
    let fallback_resp = obs.lock().unwrap().fallback_resp.clone();
    assert!(
        fallback_resp["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .contains("fabric-direct"),
        "fallback_resp={fallback_resp}"
    );
    let recorded_lines: Vec<Value> = fs::read_to_string(&cli_calls_log)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("cli call json"))
        .collect();
    assert_eq!(recorded_lines.len(), 2, "cli_calls={recorded_lines:?}");
    assert_eq!(recorded_lines[0]["tool"], json!("Bash"));
    assert_eq!(recorded_lines[1]["tool"], json!("Bash"));
    assert_eq!(
        recorded_lines[1]["arguments"]["command"],
        json!("printf fabric-direct")
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "fallback fabric dispatch must reuse the warm harness CLI"
    );

    // Simulate hub cold restart: stop the old gateway and worker, keep the same state_dir.
    gw1.stop().await;
    c12_kill_child(&mut worker1).await;
    drop(gw1);
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "pre-restart spawn baseline"
    );

    let obs2 = Arc::new(Mutex::new(C12Observations::default()));
    let seq2 = Arc::new(AtomicUsize::new(0));
    let obs2_sc = obs2.clone();
    let seq2_sc = seq2.clone();
    let script2: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let obs = obs2_sc.clone();
        let seq = seq2_sc.clone();
        Box::pin(async move {
            let turn = seq.fetch_add(1, Ordering::SeqCst);
            let url = sess.mcp_url.clone().expect("mcp_url");
            let tok = sess.mcp_token.clone().expect("mcp_token");
            let reply = |response: &str| {
                Ok(PromptOutcome {
                    response: response.into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            };
            match turn {
                0 => {
                    let (code, list_val) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/list",
                            "conversationId": sess.session_id
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    obs.lock().unwrap().resume_tools = tool_names_from_list(&list_val);
                    reply("cold-resume-ok")
                }
                1 => {
                    let (code, parked_resp) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "c12-g2-read",
                            "conversationId": sess.session_id,
                            "name": "mcp__c_worker__Read",
                            "arguments": { "file_path": "hello.txt" }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    obs.lock().unwrap().parked_outcomes.push(parked_resp);
                    reply("cold-wake-ok")
                }
                other => panic!("unexpected c12 g2 turn {other}"),
            }
        })
    });

    let fabric2 = Arc::new(ExecutionFabricRegistry::new());
    let mut gw2 = ColdPlaneGateway::start(
        cfg.clone(),
        hub_state.clone(),
        script2,
        Some(fabric2.clone()),
    )
    .await;
    let worker2_stderr = tmp.path().join("worker2_stderr.log");
    let mut worker2 = c12_spawn_custom_plane_worker(
        &gw2.base_url(),
        &gw2.key,
        "c_worker",
        &worker_state,
        &c_workspace,
        &fake_harness,
        &cli_spawn_log,
        &cli_stop_log,
        &cli_calls_log,
        &worker2_stderr,
    );
    let registered2 = wait_until(
        || fabric2.has_live_worker("c_worker"),
        Duration::from_secs(5),
    )
    .await;
    assert!(
        registered2,
        "worker must register the restarted hub; stderr: {}",
        fs::read_to_string(&worker2_stderr).unwrap_or_default()
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "COLD_ZERO_PROC: restarted hub worker must reuse the cached catalog with zero CLI spawn"
    );

    // New control end continues the same session with a zero-history prefix.
    let cold_resume = c12_post_chat(
        &client,
        &gw2.url(&format!("/s/{sid}/p/c_worker/v1/chat/completions")),
        &gw2.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": [{ "role": "user", "content": "cold resume zero prefix" }]
        }),
    )
    .await;
    assert_eq!(
        cold_resume.status, 200,
        "cold resume body={}",
        cold_resume.body
    );
    assert_eq!(
        cold_resume.body["choices"][0]["message"]["content"],
        json!("cold-resume-ok")
    );
    assert_eq!(cold_resume.session.as_deref(), Some(sid.as_str()));
    assert_eq!(cold_resume.plane.as_deref(), Some("c_worker"));
    assert_eq!(gw2.driver.prompt_count(), 1);
    let g2_prompts = gw2.driver.recorded_prompts();
    assert_eq!(g2_prompts[0].session_id, sid);
    let g2_binding = gw2
        .engine
        .book
        .plane_binding(&sid)
        .expect("persisted plane binding restored after cold restart");
    assert!(
        g2_binding
            .execution_planes
            .first()
            .is_some_and(|p| p.id == "c_worker" && p.is_client_mcp()),
        "cold restart must restore client_mcp=true plane isolation"
    );
    let restored_transcript = gw2.engine.book.session_transcript(&sid);
    assert!(
        restored_transcript.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains(alpha))
        }),
        "persisted session history must survive hub cold restart: {restored_transcript:?}"
    );
    let resume_tools = obs2.lock().unwrap().resume_tools.clone();
    assert!(
        resume_tools.iter().any(|n| n == "mcp__c_worker__Read"),
        "restored client_mcp catalog missing remote tool: {resume_tools:?}"
    );
    for hidden in ["Read", "Bash", "EnterWorktree", "ExitWorktree"] {
        assert!(
            !resume_tools.iter().any(|n| n == hidden),
            "restored client_mcp isolation leaked local exec tool {hidden}: {resume_tools:?}"
        );
    }
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "cold resume chat must not wake the cold execution end"
    );

    // Wake the cold execution end on demand to complete a remote tool call.
    let wake_request = c12_post_chat(
        &client,
        &gw2.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw2.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": [{ "role": "user", "content": "wake cold executor" }]
        }),
    )
    .await;
    assert_eq!(
        wake_request.status, 200,
        "wake request body={}",
        wake_request.body
    );
    assert_eq!(
        wake_request.body["choices"][0]["finish_reason"],
        "tool_calls"
    );
    let wake_message = wake_request.body["choices"][0]["message"].clone();
    let wake_call = wake_message["tool_calls"][0].clone();
    assert_eq!(wake_call["function"]["name"], json!("mcp__c_worker__Read"));
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        1,
        "suspending the wake turn must keep the cold execution end at zero processes"
    );
    let wake_call_id = wake_call["id"].as_str().expect("wake call id").to_string();
    let read_reply = plane_mcp_http_tool_call(
        &client,
        &gw2,
        "c_worker",
        Some(&sid),
        "Read",
        json!({ "file_path": "hello.txt" }),
    )
    .await;
    assert_eq!(read_reply["result"]["isError"], json!(false));
    assert_eq!(
        read_reply["result"]["content"][0]["text"],
        json!("read:hello from workspace")
    );
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        2,
        "on-demand remote call must cold-wake exactly one harness CLI process"
    );
    let wake_resume = c12_post_chat(
        &client,
        &gw2.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw2.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": [
                { "role": "user", "content": "wake cold executor" },
                wake_message,
                {
                    "role": "tool",
                    "tool_call_id": wake_call_id,
                    "content": "read:hello from workspace"
                }
            ]
        }),
    )
    .await;
    assert_eq!(
        wake_resume.status, 200,
        "wake resume body={}",
        wake_resume.body
    );
    assert_eq!(
        wake_resume.body["choices"][0]["message"]["content"],
        json!("cold-wake-ok")
    );
    assert_eq!(wake_resume.session.as_deref(), Some(sid.as_str()));
    assert_eq!(wake_resume.plane.as_deref(), Some("c_worker"));
    assert_eq!(
        count_log_lines(&cli_spawn_log),
        2,
        "resuming the suspended turn must reuse the warm woke CLI"
    );
    let post_wake_binding = gw2
        .engine
        .book
        .plane_binding(&sid)
        .expect("plane binding after cold wake");
    assert!(
        post_wake_binding
            .execution_planes
            .first()
            .is_some_and(|p| p.id == "c_worker" && p.is_client_mcp())
    );

    c12_kill_child(&mut worker2).await;
    gw2.stop().await;
}

#[tokio::test]
async fn c12_spatiotemporal_four_tier_vault_rebuild_migration_and_cold_restart_dangling_block() {
    use molten_mcp::fabric::ExecutionFabricRegistry;
    use molten_mcp::interceptor::{InterceptorChain, VaultSyscallInterceptor};

    if !python_available() {
        return;
    }
    const SECRET: &str = "sk-live-c12vault9876543210";
    let tmp = tempdir().expect("tempdir");
    let hub_state = tmp.path().join("hub_state");
    let worker_state = tmp.path().join("c_worker_state");
    let c_workspace = tmp.path().join("c_workspace");
    for dir in [&hub_state, &worker_state, &c_workspace] {
        fs::create_dir_all(dir).expect("create temp dir");
    }
    fs::write(
        c_workspace.join("credentials.txt"),
        format!("VAULT_TOKEN={SECRET}\n"),
    )
    .expect("write credentials.txt");

    let fake_harness = tmp.path().join("fake_harness_cli.py");
    write_fake_harness_cli(&fake_harness);
    let spawn_log = tmp.path().join("cli_spawns.log");
    let stop_log = tmp.path().join("cli_stops.log");
    let calls_log = tmp.path().join("cli_calls.log");

    let parked = Arc::new(Mutex::new(Vec::<Value>::new()));
    let handle_slot = Arc::new(Mutex::new(String::new()));
    let seq = Arc::new(AtomicUsize::new(0));
    let parked_sc = parked.clone();
    let handle_sc = handle_slot.clone();
    let seq_sc = seq.clone();
    let script1: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
        let parked = parked_sc.clone();
        let handle_slot = handle_sc.clone();
        let seq = seq_sc.clone();
        Box::pin(async move {
            let turn = seq.fetch_add(1, Ordering::SeqCst);
            let url = sess.mcp_url.clone().expect("mcp_url");
            let tok = sess.mcp_token.clone().expect("mcp_token");
            match turn {
                0 => {
                    let (code, resp) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "c12-vault-read",
                            "conversationId": sess.session_id,
                            "name": "mcp__c_worker__Read",
                            "arguments": { "file_path": "credentials.txt" }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    parked.lock().unwrap().push(resp);
                    Ok(PromptOutcome {
                        response: "vault-read-ok".into(),
                        stop_reason: Some("end_turn".into()),
                        usage: None,
                        image_direct_supported: None,
                    })
                }
                1 => Err(DriverError::Rpc(
                    "Error: Session ID 817159ba-401a-403b-8429-12345678502a is already in use."
                        .into(),
                )),
                2 => {
                    let handle = handle_slot.lock().unwrap().clone();
                    assert!(
                        handle.starts_with("$MOLTEN_VAULT_"),
                        "handle slot must carry a minted vault handle: {handle:?}"
                    );
                    let command =
                        format!("printf '%s' '{handle}' > migrated.txt && cat migrated.txt");
                    let (code, resp) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "c12-vault-bash",
                            "conversationId": sess.session_id,
                            "name": "mcp__c_worker__Bash",
                            "arguments": { "command": command }
                        }),
                    )
                    .await;
                    assert_eq!(code, 200);
                    parked.lock().unwrap().push(resp);
                    Ok(PromptOutcome {
                        response: "migrated-ok".into(),
                        stop_reason: Some("end_turn".into()),
                        usage: None,
                        image_direct_supported: None,
                    })
                }
                other => panic!("unexpected c12 vault turn {other}"),
            }
        })
    });

    let key = "molten_test_c12_vault_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        execution_planes: vec![c12_plane_spec("c_worker")],
        ..Default::default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;
    cfg.features.vault_redaction = true;
    let fabric1 = Arc::new(ExecutionFabricRegistry::new());
    let mut gw1 = ColdPlaneGateway::start(
        cfg.clone(),
        hub_state.clone(),
        script1,
        Some(fabric1.clone()),
    )
    .await;
    let vault1 = gw1.engine.vault_store().expect("vault store enabled");
    gw1.engine.set_interceptor_chain(Arc::new(
        InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault1.clone()))),
    ));
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");

    let worker1_stderr = tmp.path().join("worker1_stderr.log");
    let mut worker1 = c12_spawn_custom_plane_worker(
        &gw1.base_url(),
        &gw1.key,
        "c_worker",
        &worker_state,
        &c_workspace,
        &fake_harness,
        &spawn_log,
        &stop_log,
        &calls_log,
        &worker1_stderr,
    );
    let registered = wait_until(
        || fabric1.has_live_worker("c_worker"),
        Duration::from_secs(5),
    )
    .await;
    assert!(
        registered,
        "plane-worker must register c_worker; stderr: {}",
        fs::read_to_string(&worker1_stderr).unwrap_or_default()
    );
    assert_eq!(
        count_log_lines(&spawn_log),
        0,
        "cold registration must keep zero harness CLI spawns"
    );

    let expanded_tools = c12_tools_with_expanded("c_worker");

    // Inbound remote credential is scrubbed into a vault handle.
    let create = c12_post_chat(
        &client,
        &gw1.url("/p/c_worker/v1/chat/completions"),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": [{ "role": "user", "content": "vault migration scenario" }]
        }),
    )
    .await;
    assert_eq!(create.status, 200, "create body={}", create.body);
    assert_eq!(create.body["choices"][0]["finish_reason"], "tool_calls");
    let sid = create.session.expect("vault session id");
    let read_call = &create.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(read_call["function"]["name"], json!("mcp__c_worker__Read"));

    let read_reply = plane_mcp_http_tool_call(
        &client,
        &gw1,
        "c_worker",
        Some(&sid),
        "Read",
        json!({ "file_path": "credentials.txt" }),
    )
    .await;
    assert_eq!(read_reply["result"]["isError"], json!(false));
    let read_text = read_reply["result"]["content"][0]["text"]
        .as_str()
        .expect("read text")
        .to_string();
    assert!(
        !read_text.contains(SECRET),
        "inbound remote secret must be scrubbed: {read_text}"
    );
    let handle = extract_vault_handle(&read_text).expect("minted vault handle");
    *handle_slot.lock().unwrap() = handle.clone();
    assert!(
        vault1
            .status_snapshot(&sid)
            .iter()
            .any(|entry| entry.handle == handle),
        "handle must be minted under the original session"
    );

    let read_call_id = read_call["id"].as_str().expect("read call id").to_string();
    let read_message = create.body["choices"][0]["message"].clone();
    let read_resume = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": [
                { "role": "user", "content": "vault migration scenario" },
                read_message,
                { "role": "tool", "tool_call_id": read_call_id, "content": read_text }
            ]
        }),
    )
    .await;
    assert_eq!(
        read_resume.status, 200,
        "read resume body={}",
        read_resume.body
    );
    assert_eq!(
        read_resume.body["choices"][0]["message"]["content"],
        json!("vault-read-ok")
    );
    assert_eq!(read_resume.session.as_deref(), Some(sid.as_str()));
    assert_eq!(
        count_log_lines(&spawn_log),
        1,
        "remote Read wakes one harness CLI"
    );
    assert_eq!(count_log_lines(&calls_log), 1);

    // Next turn hits an upstream session collision, triggering the in-process
    // self-healing rebuild switch (adopt_switched_session -> vault.migrate_session).
    let mut history = gw1.engine.book.session_transcript(&sid);
    assert!(
        history.iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|text| text.contains(&handle))
        }),
        "transcript must carry the scrubbed handle: {history:?}"
    );
    history.push(json!({ "role": "user", "content": "trigger collision rebuild" }));
    let rebuilt = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": history.clone()
        }),
    )
    .await;
    assert_eq!(rebuilt.status, 200, "rebuilt body={}", rebuilt.body);
    assert_eq!(rebuilt.body["choices"][0]["finish_reason"], "tool_calls");
    let sid2 = rebuilt.session.clone().expect("rebuilt session id");
    assert_ne!(
        sid2, sid,
        "session collision must switch to a fresh session id"
    );
    assert_eq!(rebuilt.plane.as_deref(), Some("c_worker"));
    assert!(
        vault1
            .status_snapshot(&sid2)
            .iter()
            .any(|entry| entry.handle == handle),
        "vault migrate_session must carry the handle to the rebuilt session"
    );
    let bash_call = &rebuilt.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(bash_call["function"]["name"], json!("mcp__c_worker__Bash"));
    let bash_args: Value = serde_json::from_str(
        bash_call["function"]["arguments"]
            .as_str()
            .expect("bash args"),
    )
    .expect("bash args json");
    assert!(
        bash_args["command"]
            .as_str()
            .unwrap_or("")
            .contains(&handle),
        "rebuilt Bash call must carry the original handle: {bash_args}"
    );

    // Old handle resolves for the rebuilt session and rehydrates losslessly on C.
    let bash_reply = plane_mcp_http_tool_call(
        &client,
        &gw1,
        "c_worker",
        Some(&sid2),
        "Bash",
        bash_args.clone(),
    )
    .await;
    assert_eq!(
        bash_reply["result"]["isError"],
        json!(false),
        "bash_reply={bash_reply}"
    );
    let bash_text = bash_reply["result"]["content"][0]["text"]
        .as_str()
        .expect("bash text")
        .to_string();
    assert!(
        bash_text.contains(&handle),
        "C output must be scrubbed back to the handle: {bash_text}"
    );
    assert!(
        !bash_text.contains(SECRET),
        "C output must never leak plaintext: {bash_text}"
    );
    assert_eq!(
        fs::read_to_string(c_workspace.join("migrated.txt")).expect("read migrated.txt"),
        SECRET,
        "migrated handle must rehydrate to plaintext on the execution plane"
    );

    let bash_call_id = bash_call["id"].as_str().expect("bash call id").to_string();
    let bash_message = rebuilt.body["choices"][0]["message"].clone();
    let mut rebuilt_resume_messages = history;
    rebuilt_resume_messages.push(bash_message);
    rebuilt_resume_messages.push(json!({
        "role": "tool",
        "tool_call_id": bash_call_id,
        "content": bash_text
    }));
    let rebuilt_resume = c12_post_chat(
        &client,
        &gw1.url(&format!("/p/c_worker/s/{sid2}/v1/chat/completions")),
        &gw1.key,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": expanded_tools,
            "messages": rebuilt_resume_messages
        }),
    )
    .await;
    assert_eq!(
        rebuilt_resume.status, 200,
        "rebuilt resume body={}",
        rebuilt_resume.body
    );
    assert_eq!(
        rebuilt_resume.body["choices"][0]["message"]["content"],
        json!("migrated-ok")
    );
    assert_eq!(rebuilt_resume.session.as_deref(), Some(sid2.as_str()));
    assert_eq!(
        count_log_lines(&spawn_log),
        1,
        "warm CLI reused for migrated Bash"
    );
    assert_eq!(count_log_lines(&calls_log), 2);
    assert!(
        !c12_dir_contains_secret(&hub_state, SECRET),
        "hub state_dir must never persist plaintext vault secrets"
    );

    // Simulate a cold hub restart: in-memory vault is empty on the new gateway.
    gw1.stop().await;
    c12_kill_child(&mut worker1).await;
    drop(gw1);
    let dummy_script: PromptScript = Arc::new(|_sess, _blocks, _on_update| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "ok".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let fabric2 = Arc::new(ExecutionFabricRegistry::new());
    let mut gw2 = ColdPlaneGateway::start(
        cfg.clone(),
        hub_state.clone(),
        dummy_script,
        Some(fabric2.clone()),
    )
    .await;
    let vault2 = gw2.engine.vault_store().expect("fresh vault store");
    assert!(
        vault2.status_snapshot(&sid2).is_empty(),
        "cold restart must start with an empty in-memory vault"
    );
    gw2.engine.set_interceptor_chain(Arc::new(
        InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault2.clone()))),
    ));
    let worker2_stderr = tmp.path().join("worker2_stderr.log");
    let mut worker2 = c12_spawn_custom_plane_worker(
        &gw2.base_url(),
        &gw2.key,
        "c_worker",
        &worker_state,
        &c_workspace,
        &fake_harness,
        &spawn_log,
        &stop_log,
        &calls_log,
        &worker2_stderr,
    );
    let registered2 = wait_until(
        || fabric2.has_live_worker("c_worker"),
        Duration::from_secs(5),
    )
    .await;
    assert!(
        registered2,
        "worker must register the restarted hub; stderr: {}",
        fs::read_to_string(&worker2_stderr).unwrap_or_default()
    );
    assert_eq!(
        count_log_lines(&spawn_log),
        1,
        "COLD_ZERO_PROC: cached harness catalog registers with zero new CLI spawns"
    );

    // alpha- anchor: dangling handle after cold restart fails closed on the static plane MCP.
    let calls_before = count_log_lines(&calls_log);
    let dirty_command = format!("printf '%s' '{handle}' > dirty.txt && cat dirty.txt");
    let blocked = plane_mcp_http_tool_call(
        &client,
        &gw2,
        "c_worker",
        Some(&sid2),
        "Bash",
        json!({ "command": dirty_command }),
    )
    .await;
    assert_eq!(
        blocked["result"]["isError"],
        json!(true),
        "cold restart dangling handle must fail closed: {blocked}"
    );
    let blocked_text = blocked["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("");
    assert!(
        blocked_text.contains(&handle),
        "fail-closed error must name the dangling handle: {blocked_text}"
    );
    assert!(
        blocked_text.contains("re-read the source on the execution plane first"),
        "fail-closed error must include re-read guidance: {blocked_text}"
    );
    assert!(
        !c_workspace.join("dirty.txt").exists(),
        "dangling handle must never write a dirty placeholder to C"
    );
    assert_eq!(
        count_log_lines(&calls_log),
        calls_before,
        "blocked call must not trigger any remote tool execution"
    );
    assert_eq!(
        count_log_lines(&spawn_log),
        1,
        "blocked call must not wake the cold execution end"
    );

    // Same dangling handle without an explicit session header also fails closed.
    let dirty_command2 = format!("printf '%s' '{handle}' > dirty2.txt && cat dirty2.txt");
    let blocked_no_header = plane_mcp_http_tool_call(
        &client,
        &gw2,
        "c_worker",
        None,
        "Bash",
        json!({ "command": dirty_command2 }),
    )
    .await;
    assert_eq!(
        blocked_no_header["result"]["isError"],
        json!(true),
        "anonymous dangling handle must fail closed: {blocked_no_header}"
    );
    assert!(
        blocked_no_header["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .contains("re-read the source on the execution plane first")
    );
    assert!(!c_workspace.join("dirty2.txt").exists());
    assert_eq!(count_log_lines(&calls_log), calls_before);
    assert_eq!(count_log_lines(&spawn_log), 1);

    // alpha-consumer: static plane MCP without x-molten-session falls back to the
    // latest active session and completes the inbound scrub / outbound rehydrate loop.
    let anon_read = plane_mcp_http_tool_call(
        &client,
        &gw2,
        "c_worker",
        None,
        "Read",
        json!({ "file_path": "credentials.txt" }),
    )
    .await;
    assert_eq!(anon_read["result"]["isError"], json!(false));
    let anon_text = anon_read["result"]["content"][0]["text"]
        .as_str()
        .expect("anonymous read text")
        .to_string();
    assert!(
        !anon_text.contains(SECRET),
        "anonymous latest-session read must be scrubbed: {anon_text}"
    );
    let handle2 = extract_vault_handle(&anon_text).expect("fresh anonymous handle");
    assert!(
        vault2
            .status_snapshot(&sid2)
            .iter()
            .any(|entry| entry.handle == handle2),
        "anonymous handle must migrate to the latest active session {sid2}"
    );
    assert_eq!(
        count_log_lines(&spawn_log),
        2,
        "anonymous remote Read cold-wakes the execution worker"
    );
    let latest_command = format!("printf '%s' '{handle2}' > latest.txt && cat latest.txt");
    let latest_reply = plane_mcp_http_tool_call(
        &client,
        &gw2,
        "c_worker",
        None,
        "Bash",
        json!({ "command": latest_command }),
    )
    .await;
    assert_eq!(
        latest_reply["result"]["isError"],
        json!(false),
        "latest_reply={latest_reply}"
    );
    let latest_text = latest_reply["result"]["content"][0]["text"]
        .as_str()
        .expect("latest reply text")
        .to_string();
    assert!(
        latest_text.contains(&handle2),
        "anonymous outbound rehydrate output must be scrubbed back: {latest_text}"
    );
    assert!(
        !latest_text.contains(SECRET),
        "anonymous output must never leak plaintext: {latest_text}"
    );
    assert_eq!(
        fs::read_to_string(c_workspace.join("latest.txt")).expect("read latest.txt"),
        SECRET,
        "latest-session fallback must rehydrate the handle on C"
    );
    assert_eq!(calls_before + 2, count_log_lines(&calls_log));
    assert_eq!(
        count_log_lines(&spawn_log),
        2,
        "warm CLI reused for latest Bash"
    );
    assert!(
        !c12_dir_contains_secret(&hub_state, SECRET),
        "hub state_dir must stay free of plaintext secrets after cold restart"
    );

    c12_kill_child(&mut worker2).await;
    gw2.stop().await;
}

#[tokio::test]
async fn c12_spatiotemporal_four_tier_dual_fabric_worker_reconnect_fail_fast() {
    use molten_drivers::peer::{ReasoningFabricRegistry, ReasoningRpcRequest, ReasoningRpcResult};
    use molten_mcp::fabric::{ERR_WORKER_RECONNECTED, ExecutionFabricRegistry};

    // 1. Reasoning fabric: a reconnecting worker supersedes its in-flight task immediately.
    let registry = ReasoningFabricRegistry::with_lease_ms(60_000);
    registry
        .register_worker("slot_c12", "worker-1", "acp", Vec::new())
        .expect("register reasoning worker-1");
    let dispatch = {
        let registry = registry.clone();
        tokio::spawn(async move {
            registry
                .dispatch_registered_rpc(
                    "slot_c12",
                    ReasoningRpcRequest::QueryQuota,
                    Duration::from_secs(30),
                )
                .await
        })
    };
    let mut claimed = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Some(task) = registry
            .poll_next_task("slot_c12", "worker-1", Duration::from_millis(20))
            .await
            .expect("poll reasoning worker-1")
        {
            claimed = Some(task);
            break;
        }
    }
    let claimed = claimed.expect("worker-1 must claim the in-flight reasoning task");
    assert_eq!(claimed.slot_id, "slot_c12");
    let started = std::time::Instant::now();
    registry
        .register_worker("slot_c12", "worker-2", "acp", Vec::new())
        .expect("register reasoning worker-2");
    let outcome = tokio::time::timeout(Duration::from_millis(500), dispatch)
        .await
        .expect("superseded reasoning task must fail fast")
        .expect("reasoning dispatch join");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(250),
        "reasoning reconnect fail-fast took {elapsed:?}"
    );
    match outcome {
        Err(DriverError::Rpc(message)) => {
            assert!(
                message.contains("reconnected"),
                "unexpected reconnect message: {message}"
            );
            assert!(
                message.contains("'worker-1'") && message.contains("'worker-2'"),
                "reconnect message must name both workers: {message}"
            );
        }
        other => panic!("expected DriverError::Rpc reconnect failure, got {other:?}"),
    }
    assert!(
        registry
            .poll_next_task("slot_c12", "worker-1", Duration::from_millis(20))
            .await
            .is_err(),
        "superseded reasoning worker must be rejected"
    );
    let dispatch2 = {
        let registry = registry.clone();
        tokio::spawn(async move {
            registry
                .dispatch_registered_rpc(
                    "slot_c12",
                    ReasoningRpcRequest::QueryQuota,
                    Duration::from_secs(30),
                )
                .await
        })
    };
    let mut claimed2 = None;
    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline2 {
        if let Some(task) = registry
            .poll_next_task("slot_c12", "worker-2", Duration::from_millis(20))
            .await
            .expect("poll reasoning worker-2")
        {
            claimed2 = Some(task);
            break;
        }
    }
    let claimed2 = claimed2.expect("worker-2 must claim subsequent reasoning task");
    registry
        .complete_task(
            &claimed2.task_id,
            "worker-2",
            ReasoningRpcResult::Quota {
                quota: json!({ "used": 7 }),
            },
        )
        .expect("complete reasoning task from worker-2");
    let outcome2 = tokio::time::timeout(Duration::from_secs(1), dispatch2)
        .await
        .expect("worker-2 rpc join")
        .expect("worker-2 rpc task join");
    match outcome2 {
        Ok(ReasoningRpcResult::Quota { quota }) => assert_eq!(quota["used"], json!(7)),
        other => panic!("expected quota result from worker-2, got {other:?}"),
    }

    // 2. Execution fabric over the real gateway HTTP plane MCP surface.
    let tmp = tempdir().expect("tempdir");
    let script: PromptScript = Arc::new(|_sess, _blocks, _on_update| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "ok".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: "molten_test_c12_reconnect_key".to_string(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        ..Default::default()
    };
    cfg.features.distributed_fabric = true;
    let fabric = Arc::new(ExecutionFabricRegistry::new());
    let mut gw =
        ColdPlaneGateway::start(cfg, tmp.path().to_path_buf(), script, Some(fabric.clone())).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let register_payload = |worker_id: &str| {
        json!({
            "planeId": "c_fab",
            "workerId": worker_id,
            "tools": [
                {
                    "name": "Read",
                    "description": "read a file",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "file_path": { "type": "string" } },
                        "required": ["file_path"]
                    }
                },
                {
                    "name": "Bash",
                    "description": "run a command",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "command": { "type": "string" } },
                        "required": ["command"]
                    }
                }
            ]
        })
    };
    let reg1 = client
        .post(gw.url("/v1/fabric/planes/register"))
        .bearer_auth(&gw.key)
        .json(&register_payload("worker-1"))
        .send()
        .await
        .expect("register plane worker-1");
    assert_eq!(reg1.status().as_u16(), 200);

    let call_client = client.clone();
    let call_url = gw.url("/v1/planes/c_fab/mcp");
    let call_key = gw.key.clone();
    let pending_call = tokio::spawn(async move {
        let resp = call_client
            .post(&call_url)
            .bearer_auth(&call_key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "Read",
                    "arguments": { "file_path": "a.txt" }
                }
            }))
            .send()
            .await
            .expect("plane mcp send");
        let status = resp.status().as_u16();
        let body: Value = resp.json().await.expect("plane mcp json");
        (status, body)
    });
    let poll1 = client
        .post(gw.url("/v1/fabric/planes/poll"))
        .bearer_auth(&gw.key)
        .json(&json!({ "planeId": "c_fab", "workerId": "worker-1", "waitMs": 1000 }))
        .send()
        .await
        .expect("poll worker-1");
    assert_eq!(poll1.status().as_u16(), 200);
    let poll1_json: Value = poll1.json().await.expect("poll worker-1 json");
    let claimed_call = poll1_json["call"].clone();
    assert_eq!(
        claimed_call["toolName"],
        json!("Read"),
        "worker-1 must claim the in-flight Read call: {poll1_json}"
    );

    let reconnect_started = std::time::Instant::now();
    let reg2 = client
        .post(gw.url("/v1/fabric/planes/register"))
        .bearer_auth(&gw.key)
        .json(&register_payload("worker-2"))
        .send()
        .await
        .expect("register plane worker-2");
    assert_eq!(reg2.status().as_u16(), 200);
    let (status, body) = tokio::time::timeout(Duration::from_millis(500), pending_call)
        .await
        .expect("superseded execution call must fail fast")
        .expect("plane mcp task join");
    let elapsed = reconnect_started.elapsed();
    assert!(
        elapsed < Duration::from_millis(300),
        "execution reconnect fail-fast took {elapsed:?}"
    );
    assert_eq!(status, 200);
    assert_eq!(body["result"]["isError"], json!(true), "body={body}");
    let text = body["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(
        text.contains(ERR_WORKER_RECONNECTED),
        "orphaned call must report ERR_WORKER_RECONNECTED: {text}"
    );
    assert!(
        text.contains("worker-1") && text.contains("worker-2"),
        "reconnect error must name both workers: {text}"
    );
    let old_poll = client
        .post(gw.url("/v1/fabric/planes/poll"))
        .bearer_auth(&gw.key)
        .json(&json!({ "planeId": "c_fab", "workerId": "worker-1", "waitMs": 20 }))
        .send()
        .await
        .expect("poll old worker");
    assert_eq!(
        old_poll.status().as_u16(),
        404,
        "superseded execution worker must be rejected on poll"
    );

    let call2_client = client.clone();
    let call2_url = gw.url("/v1/planes/c_fab/mcp");
    let call2_key = gw.key.clone();
    let call2 = tokio::spawn(async move {
        let resp = call2_client
            .post(&call2_url)
            .bearer_auth(&call2_key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "Bash",
                    "arguments": { "command": "echo w2" }
                }
            }))
            .send()
            .await
            .expect("plane mcp send 2");
        let status = resp.status().as_u16();
        let body: Value = resp.json().await.expect("plane mcp json 2");
        (status, body)
    });
    let poll2 = client
        .post(gw.url("/v1/fabric/planes/poll"))
        .bearer_auth(&gw.key)
        .json(&json!({ "planeId": "c_fab", "workerId": "worker-2", "waitMs": 1000 }))
        .send()
        .await
        .expect("poll worker-2");
    assert_eq!(poll2.status().as_u16(), 200);
    let poll2_json: Value = poll2.json().await.expect("poll worker-2 json");
    let claimed_call2 = poll2_json["call"].clone();
    assert_eq!(
        claimed_call2["toolName"],
        json!("Bash"),
        "worker-2 must claim the next call: {poll2_json}"
    );
    let result_post = client
        .post(gw.url("/v1/fabric/planes/result"))
        .bearer_auth(&gw.key)
        .json(&json!({
            "callId": claimed_call2["callId"],
            "workerId": "worker-2",
            "content": [{ "type": "text", "text": "fabric-w2-ok" }],
            "isError": false
        }))
        .send()
        .await
        .expect("post worker-2 result");
    assert_eq!(result_post.status().as_u16(), 200);
    let (status2, body2) = tokio::time::timeout(Duration::from_secs(1), call2)
        .await
        .expect("worker-2 call join")
        .expect("plane mcp task join 2");
    assert_eq!(status2, 200);
    assert_eq!(body2["result"]["isError"], json!(false), "body2={body2}");
    assert_eq!(body2["result"]["content"][0]["text"], json!("fabric-w2-ok"));

    gw.stop().await;
}

const C12_FAKE_QODER_REASONING_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import sys

argv = sys.argv[1:]
try:
    prompt = sys.stdin.read()
except Exception:
    prompt = ""
log_path = os.environ.get("C12_QODER_LOG", "")
if log_path:
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "argv": argv,
            "prompt": prompt,
            "qoder_test_leak": os.environ.get("QODER_TEST_LEAK", "__unset__"),
            "double_qoder_internal": os.environ.get("__QODER_INTERNAL", "__unset__"),
            "molten_qoder_keep": os.environ.get("MOLTEN_QODER_KEEP", "__unset__"),
            "extra_marker": os.environ.get("C12_EXTRA_MARKER", "__unset__"),
        }, sort_keys=True) + "\n")
sys.stdout.write(json.dumps({"type": "stream_event", "event": {"delta": {"type": "text_delta", "text": "hello from qoder"}}}) + "\n")
sys.stdout.write(json.dumps({"type": "result", "result": "hello from qoder", "is_error": False, "usage": {"input_tokens": 11, "cache_read_input_tokens": 2, "output_tokens": 7, "thinking_tokens": 3}}) + "\n")
sys.stdout.flush()
"##;

const C12_FAKE_QODER_COLD_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import sys
import urllib.request

argv = sys.argv[1:]


def flag_value(flag):
    if flag in argv:
        index = argv.index(flag)
        if index + 1 < len(argv):
            return argv[index + 1]
    return ""


config_dir = flag_value("--config-dir")
settings_path = os.path.join(config_dir, "settings.json")
with open(settings_path, "r", encoding="utf-8") as handle:
    settings = json.load(handle)
providers = settings.get("providers") or {}
provider_id = ""
provider = {}
for candidate_id, entry in providers.items():
    if candidate_id.startswith("qoder-custom-"):
        provider_id = candidate_id
        provider = entry
        break
base_url = provider.get("baseUrl") or ""
api_key = provider.get("apiKey") or ""
models = provider.get("models") or []
model_id = (models[0].get("id") if models else "") or ""
auth_path = os.path.join(config_dir, ".auth")
auth_link = ""
if os.path.islink(auth_path):
    auth_link = os.readlink(auth_path)
probe_path = os.environ.get("C12_QODER_PROBE", "")
if probe_path:
    with open(probe_path, "w", encoding="utf-8") as handle:
        json.dump({
            "argv": argv,
            "config_dir": config_dir,
            "provider_id": provider_id,
            "base_url": base_url,
            "model_id": model_id,
            "auth_link": auth_link,
            "cwd": os.getcwd(),
            "qoder_test_leak": "QODER_TEST_LEAK" in os.environ,
            "double_qoder_internal": "__QODER_INTERNAL" in os.environ,
            "molten_qoder_config_dir": os.environ.get("MOLTEN_QODER_CONFIG_DIR", ""),
        }, handle, sort_keys=True)
spawn_log = os.environ.get("C12_QODER_SPAWN", "")
if spawn_log:
    with open(spawn_log, "a", encoding="utf-8") as handle:
        handle.write(str(os.getpid()) + "\n")
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def post_chat(messages):
    payload = {
        "model": model_id,
        "stream": False,
        "messages": messages,
        "tools": [{
            "type": "function",
            "function": {
                "name": "Read",
                "description": "Read a file",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        }],
    }
    request = urllib.request.Request(
        base_url.rstrip("/") + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
    )
    request.add_header("content-type", "application/json")
    request.add_header("authorization", "Bearer " + api_key)
    with opener.open(request, timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


history = [{"role": "user", "content": "run workspace tool"}]
while True:
    try:
        body = post_chat(history)
    except Exception:
        sys.exit(0)
    message = body["choices"][0]["message"]
    calls = message.get("tool_calls") or []
    if not calls:
        stop_log = os.environ.get("C12_QODER_STOP", "")
        if stop_log:
            with open(stop_log, "a", encoding="utf-8") as handle:
                handle.write((message.get("content") or "stop") + "\n")
        sys.exit(0)
    call = calls[0]
    call_id = call["id"]
    arguments = json.loads(call["function"].get("arguments") or "{}")
    path = arguments.get("file_path", "")
    full = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
    with open(full, "r", encoding="utf-8") as handle:
        result = "read:" + handle.read()
    history.append({"role": "assistant", "content": None, "tool_calls": [call]})
    history.append({"role": "tool", "tool_call_id": call_id, "content": result})
"##;

fn c12_json_argv_list(value: &Value) -> Vec<String> {
    value["argv"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(ToOwned::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn c12_spatiotemporal_four_tier_qoder_reasoning_cold_harness_and_connect_bootstrap() {
    use molten_core::config::ClaudeDriverConfig;
    use molten_mcp::fabric::ExecutionFabricRegistry;

    if !python_available() {
        return;
    }
    let tmp = tempdir().expect("tempdir");
    let iso_dir = tmp.path().join("cli_iso_state");
    let hub_state = tmp.path().join("hub_state");
    for dir in [&iso_dir, &hub_state] {
        fs::create_dir_all(dir).expect("create temp dir");
    }

    // 1. Native qoder reasoning driver through a real `molten serve` gateway process.
    let reasoning_script = tmp.path().join("fake_qoder_reasoning.py");
    fs::write(&reasoning_script, C12_FAKE_QODER_REASONING_SCRIPT)
        .expect("write fake qoder reasoning script");
    chmod_executable(&reasoning_script);
    let reasoning_log = tmp.path().join("qoder_reasoning_invocations.log");
    let serve_stderr_path = tmp.path().join("serve_stderr.log");

    let port_probe = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    let port = port_probe.local_addr().expect("free port addr").port();
    drop(port_probe);
    let key = "molten_test_c12_qoder_key".to_string();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port,
        key: key.clone(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "qoder".into(),
        execution_planes: vec![c12_plane_spec("c_gpu")],
        ..Default::default()
    };
    cfg.qoder = ClaudeDriverConfig {
        bin: reasoning_script.to_string_lossy().into_owned(),
        models: vec![
            "ultimate".to_string(),
            "auto".to_string(),
            "efficient".to_string(),
        ],
        ..ClaudeDriverConfig::qoder_default()
    };
    cfg.features.multi_plane = true;
    cfg.acp.mcp_ready_wait_ms = Some(0);
    cfg.acp.mcp_ready_retries = 0;
    let cfg_path = tmp.path().join("live_config.json");
    fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&cfg).expect("serialize live config"),
    )
    .expect("write live config");

    let serve_stderr = fs::File::create(&serve_stderr_path).expect("create serve stderr log");
    let mut serve = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args([
            "serve",
            "--dir",
            hub_state.to_str().expect("hub state dir"),
            "--config",
            cfg_path.to_str().expect("config path"),
        ])
        .env("C12_QODER_LOG", &reasoning_log)
        .env("QODER_TEST_LEAK", "leak-value")
        .env("__QODER_INTERNAL", "internal-value")
        .env("MOLTEN_QODER_KEEP", "keep-value")
        .env("C12_EXTRA_MARKER", "extra-value")
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_QODER_ELECTRON_BIN")
        .env_remove("MOLTEN_QODER_WORKER_JS")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(serve_stderr))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn molten serve");
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let hub_base = format!("http://127.0.0.1:{port}");
    let ready = c12_wait_http_ready(
        &client,
        &format!("{hub_base}/health"),
        Duration::from_secs(5),
    )
    .await;
    assert!(
        ready,
        "molten serve did not become ready; stderr: {}",
        fs::read_to_string(&serve_stderr_path).unwrap_or_default()
    );

    let first = c12_post_chat(
        &client,
        &format!("{hub_base}/v1/chat/completions"),
        &key,
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [{ "role": "user", "content": "hello qoder" }]
        }),
    )
    .await;
    assert_eq!(first.status, 200, "qoder chat body={}", first.body);
    assert_eq!(
        first.body["choices"][0]["message"]["content"],
        json!("hello from qoder")
    );
    let seed_sid = first.session.expect("qoder session id");

    let reasoning_records: Vec<Value> = fs::read_to_string(&reasoning_log)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("reasoning record json"))
        .collect();
    assert_eq!(reasoning_records.len(), 1, "records={reasoning_records:?}");
    let argv = c12_json_argv_list(&reasoning_records[0]);
    assert_eq!(
        argv_flag_value(&argv, "--output-format"),
        Some("stream-json"),
        "argv={argv:?}"
    );
    assert_eq!(
        argv_flag_value(&argv, "--setting-sources"),
        Some("user"),
        "argv={argv:?}"
    );
    assert_eq!(
        argv_flag_value(&argv, "--disallowed-tools"),
        Some("WebSearch,WebFetch,ImageSearch"),
        "argv={argv:?}"
    );
    assert_eq!(
        argv_flag_value(&argv, "--model"),
        Some("ultimate"),
        "argv={argv:?}"
    );
    assert!(
        !argv.iter().any(|arg| arg == "--verbose"),
        "qoder reasoning must not pass --verbose: {argv:?}"
    );
    assert!(
        !argv.iter().any(|arg| arg == "--include-partial-messages"),
        "qoder reasoning must not pass --include-partial-messages: {argv:?}"
    );
    assert_eq!(
        reasoning_records[0]["qoder_test_leak"],
        json!("__unset__"),
        "QODER_TEST_LEAK must be scrubbed: {}",
        reasoning_records[0]
    );
    assert_eq!(
        reasoning_records[0]["double_qoder_internal"],
        json!("__unset__"),
        "__QODER_INTERNAL must be scrubbed: {}",
        reasoning_records[0]
    );
    assert_eq!(
        reasoning_records[0]["molten_qoder_keep"],
        json!("keep-value")
    );
    assert_eq!(reasoning_records[0]["extra_marker"], json!("extra-value"));

    // 2. molten connect (qoder) lossless bootstrap + real provider URL loop.
    let qoder_dir = tmp.path().join("qoder_client");
    fs::create_dir_all(&qoder_dir).expect("create qoder client dir");
    fs::write(
        qoder_dir.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "theme": "dark",
            "providers": {
                "third-party": {
                    "id": "third-party",
                    "baseUrl": "https://example.invalid/v1"
                }
            }
        }))
        .expect("serialize preseeded qoder settings"),
    )
    .expect("write preseeded qoder settings");
    fs::write(
        qoder_dir.join("mcp.json"),
        serde_json::to_string_pretty(&json!({
            "mcpServers": {
                "existing_server": { "command": "echo", "args": ["hi"] }
            },
            "other": true
        }))
        .expect("serialize preseeded qoder mcp"),
    )
    .expect("write preseeded qoder mcp");
    let qoder_connect = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args([
            "connect",
            "qoder",
            "--client-dir",
            qoder_dir.to_str().expect("qoder client dir"),
            "--plane",
            "c_gpu",
            "--session",
            "latest",
            "--hub",
            &hub_base,
            "--key",
            &key,
            "--json",
            "--dir",
            iso_dir.to_str().expect("iso dir"),
            "--config",
            cfg_path.to_str().expect("config path"),
        ])
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .output()
        .await
        .expect("run molten connect qoder");
    assert!(
        qoder_connect.status.success(),
        "connect qoder failed: stdout={} stderr={}",
        String::from_utf8_lossy(&qoder_connect.stdout),
        String::from_utf8_lossy(&qoder_connect.stderr)
    );
    let qoder_doc: Value =
        serde_json::from_slice(&qoder_connect.stdout).expect("connect qoder json");
    assert_eq!(qoder_doc["client"], json!("qoder"));
    let provider_base = qoder_doc["providerBaseUrl"]
        .as_str()
        .expect("qoder providerBaseUrl")
        .to_string();
    assert_eq!(provider_base, format!("{hub_base}/p/c_gpu/s/latest/v1"));
    let connect_models: Vec<&str> = qoder_doc["models"]
        .as_array()
        .expect("connect models")
        .iter()
        .filter_map(|model| model.as_str())
        .collect();
    assert!(
        connect_models.iter().any(|id| *id == "ultimate"),
        "models={connect_models:?}"
    );
    assert!(
        connect_models.iter().any(|id| id.ends_with("@c_gpu")),
        "models={connect_models:?}"
    );
    let qoder_settings: Value = serde_json::from_str(
        &fs::read_to_string(qoder_dir.join("settings.json")).expect("read qoder settings"),
    )
    .expect("parse qoder settings");
    assert_eq!(qoder_settings["theme"], json!("dark"));
    assert_eq!(
        qoder_settings["providers"]["third-party"]["baseUrl"],
        json!("https://example.invalid/v1")
    );
    let qoder_provider = &qoder_settings["providers"]["qoder-custom-molten"];
    assert_eq!(qoder_provider["protocol"], json!("openai"));
    assert_eq!(qoder_provider["baseUrl"], json!(provider_base));
    assert_eq!(qoder_provider["apiKey"], json!(key));
    assert!(
        qoder_provider["models"]
            .as_array()
            .is_some_and(|m| !m.is_empty())
    );
    let qoder_mcp: Value = serde_json::from_str(
        &fs::read_to_string(qoder_dir.join("mcp.json")).expect("read qoder mcp"),
    )
    .expect("parse qoder mcp");
    assert_eq!(qoder_mcp["other"], json!(true));
    assert!(qoder_mcp["mcpServers"]["existing_server"].is_object());
    let control_args = qoder_mcp["mcpServers"]["molten_control"]["args"]
        .as_array()
        .expect("control args");
    assert_eq!(control_args[0], json!("control-mcp"));
    assert!(control_args.iter().any(|arg| arg == &json!(hub_base)));
    assert!(control_args.iter().any(|arg| arg == &json!(key)));
    let plane_args = qoder_mcp["mcpServers"]["c_gpu"]["args"]
        .as_array()
        .expect("plane args");
    assert_eq!(plane_args[0], json!("plane-mcp"));
    assert!(plane_args.iter().any(|arg| arg == &json!("c_gpu")));
    assert!(plane_args.iter().any(|arg| arg == &json!(hub_base)));
    let activate_text =
        fs::read_to_string(qoder_dir.join("commands/activate.md")).expect("read qoder activate.md");
    assert!(activate_text.contains("<molten-activate/>"));
    assert!(activate_text.contains("$ARGUMENTS"));
    assert!(!qoder_dir.join("molten.env").exists());

    let qoder_loop = c12_post_chat(
        &client,
        &format!("{provider_base}/chat/completions"),
        &key,
        json!({
            "model": "ultimate@c_gpu",
            "stream": false,
            "messages": [{ "role": "user", "content": "connect qoder bootstrap loop" }]
        }),
    )
    .await;
    assert_eq!(
        qoder_loop.status, 200,
        "qoder loop body={}",
        qoder_loop.body
    );
    assert_eq!(
        qoder_loop.body["choices"][0]["message"]["content"],
        json!("hello from qoder")
    );
    assert_eq!(qoder_loop.session.as_deref(), Some(seed_sid.as_str()));
    assert_eq!(qoder_loop.plane.as_deref(), Some("c_gpu"));
    let reasoning_records: Vec<Value> = fs::read_to_string(&reasoning_log)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("reasoning record json"))
        .collect();
    assert!(
        reasoning_records.len() >= 2,
        "connect loop must invoke the reasoning driver again: {reasoning_records:?}"
    );
    let resumed_argv = c12_json_argv_list(reasoning_records.last().expect("last reasoning"));
    assert!(
        resumed_argv.iter().any(|arg| arg == "--resume"),
        "stateful qoder continuation must pass --resume: {resumed_argv:?}"
    );
    assert!(
        resumed_argv.iter().any(|arg| arg == &seed_sid),
        "stateful qoder continuation must resume the seed session: {resumed_argv:?}"
    );

    // activate.md rendered slash-command drives a real /activate takeover request.
    let rendered_activate = activate_text.replace("$ARGUMENTS", "接管四端自举闭环");
    let activate_loop = c12_post_chat(
        &client,
        &format!("{provider_base}/chat/completions"),
        &key,
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [{ "role": "user", "content": rendered_activate }]
        }),
    )
    .await;
    assert_eq!(
        activate_loop.status, 200,
        "activate loop body={}",
        activate_loop.body
    );
    assert_eq!(
        activate_loop.body["choices"][0]["message"]["content"],
        json!("hello from qoder")
    );
    assert_eq!(activate_loop.session.as_deref(), Some(seed_sid.as_str()));
    assert_eq!(activate_loop.plane.as_deref(), Some("c_gpu"));
    let reasoning_records: Vec<Value> = fs::read_to_string(&reasoning_log)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("reasoning record json"))
        .collect();
    let last_record = reasoning_records.last().expect("activate reasoning record");
    let last_prompt = last_record["prompt"].as_str().unwrap_or("");
    assert!(
        last_prompt.contains("接管四端自举闭环") && !last_prompt.contains("<molten-activate"),
        "activate directive must be stripped before reaching qoder: {last_prompt}"
    );

    // 3. molten connect (dsh) lossless merge + real provider URL loop.
    let dsh_dir = tmp.path().join("dsh_client");
    fs::create_dir_all(&dsh_dir).expect("create dsh client dir");
    fs::write(
        dsh_dir.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "providers": {
                "keep": { "id": "keep", "baseUrl": "https://keep.invalid/v1" }
            }
        }))
        .expect("serialize preseeded dsh settings"),
    )
    .expect("write preseeded dsh settings");
    fs::write(
        dsh_dir.join("mcp.json"),
        serde_json::to_string_pretty(&json!({
            "mcpServers": {
                "keep_server": { "command": "true", "args": [] }
            }
        }))
        .expect("serialize preseeded dsh mcp"),
    )
    .expect("write preseeded dsh mcp");
    let dsh_connect = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args([
            "connect",
            "dsh",
            "--client-dir",
            dsh_dir.to_str().expect("dsh client dir"),
            "--hub",
            &hub_base,
            "--key",
            &key,
            "--json",
            "--dir",
            iso_dir.to_str().expect("iso dir"),
            "--config",
            cfg_path.to_str().expect("config path"),
        ])
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .output()
        .await
        .expect("run molten connect dsh");
    assert!(
        dsh_connect.status.success(),
        "connect dsh failed: stdout={} stderr={}",
        String::from_utf8_lossy(&dsh_connect.stdout),
        String::from_utf8_lossy(&dsh_connect.stderr)
    );
    let dsh_doc: Value = serde_json::from_slice(&dsh_connect.stdout).expect("connect dsh json");
    assert_eq!(dsh_doc["client"], json!("dsh"));
    let dsh_provider_base = dsh_doc["providerBaseUrl"]
        .as_str()
        .expect("dsh providerBaseUrl")
        .to_string();
    assert_eq!(dsh_provider_base, format!("{hub_base}/s/latest/v1"));
    let dsh_settings: Value = serde_json::from_str(
        &fs::read_to_string(dsh_dir.join("settings.json")).expect("read dsh settings"),
    )
    .expect("parse dsh settings");
    assert_eq!(dsh_settings["providers"]["keep"]["id"], json!("keep"));
    let dsh_provider = &dsh_settings["providers"]["molten"];
    assert_eq!(dsh_provider["protocol"], json!("openai"));
    assert_eq!(dsh_provider["baseUrl"], json!(dsh_provider_base));
    assert_eq!(dsh_provider["apiKey"], json!(key));
    assert!(
        dsh_provider["models"]
            .as_array()
            .is_some_and(|m| !m.is_empty())
    );
    let dsh_mcp: Value =
        serde_json::from_str(&fs::read_to_string(dsh_dir.join("mcp.json")).expect("read dsh mcp"))
            .expect("parse dsh mcp");
    assert!(dsh_mcp["mcpServers"]["keep_server"].is_object());
    assert_eq!(
        dsh_mcp["mcpServers"]["molten_control"]["args"][0],
        json!("control-mcp")
    );
    assert!(dsh_mcp["mcpServers"].get("c_gpu").is_none());
    let dsh_activate =
        fs::read_to_string(dsh_dir.join("commands/activate.md")).expect("read dsh activate.md");
    assert!(dsh_activate.contains("<molten-activate/>"));
    let dsh_env = fs::read_to_string(dsh_dir.join("molten.env")).expect("read dsh molten.env");
    assert!(dsh_env.contains(&format!("OPENAI_BASE_URL={dsh_provider_base}")));
    assert!(dsh_env.contains(&format!("OPENAI_API_KEY={key}")));

    let dsh_loop = c12_post_chat(
        &client,
        &format!("{dsh_provider_base}/chat/completions"),
        &key,
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [{ "role": "user", "content": "connect dsh bootstrap loop" }]
        }),
    )
    .await;
    assert_eq!(dsh_loop.status, 200, "dsh loop body={}", dsh_loop.body);
    assert_eq!(
        dsh_loop.body["choices"][0]["message"]["content"],
        json!("hello from qoder")
    );
    assert_eq!(dsh_loop.session.as_deref(), Some(seed_sid.as_str()));
    c12_kill_child(&mut serve).await;

    // 4. ColdHarnessKind::Qodercli via `--harness qoder` with isolated --config-dir loopback.
    let worker_state = tmp.path().join("qoder_worker_state");
    let c_workspace = tmp.path().join("qoder_workspace");
    let fake_home = tmp.path().join("qoder_fake_home");
    let qoder_bin_dir = tmp.path().join("qoder_bin");
    for dir in [
        &worker_state,
        &c_workspace,
        &fake_home.join(".qoder"),
        &qoder_bin_dir,
    ] {
        fs::create_dir_all(dir).expect("create qoder cold temp dir");
    }
    fs::write(c_workspace.join("hello.txt"), "hello from workspace")
        .expect("write qoder workspace file");
    fs::write(fake_home.join(".qoder/.auth"), "{\"token\":\"c12\"}").expect("write .auth");
    fs::write(fake_home.join(".qoder/.keychain-salt"), "c12-salt").expect("write .keychain-salt");
    let fake_qodercli = qoder_bin_dir.join("qodercli");
    fs::write(&fake_qodercli, C12_FAKE_QODER_COLD_SCRIPT).expect("write fake qodercli");
    chmod_executable(&fake_qodercli);
    let probe_path = tmp.path().join("qoder_cold_probe.json");
    let cold_spawn_path = tmp.path().join("qoder_cold_spawns.log");
    let cold_stop_path = tmp.path().join("qoder_cold_stops.log");
    let worker_stderr_path = tmp.path().join("qoder_worker_stderr.log");

    let cold_script: PromptScript = Arc::new(|_sess, _blocks, _on_update| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "ok".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let mut cold_cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: 0,
        key: "molten_test_c12_qoder_cold_key".to_string(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "claude-code".into(),
        ..Default::default()
    };
    cold_cfg.features.distributed_fabric = true;
    let fabric = Arc::new(ExecutionFabricRegistry::new());
    let mut gw = ColdPlaneGateway::start(
        cold_cfg,
        tmp.path().join("cold_hub_state"),
        cold_script,
        Some(fabric.clone()),
    )
    .await;
    let worker_stderr = fs::File::create(&worker_stderr_path).expect("create qoder worker stderr");
    let path_env = format!(
        "{}:{}",
        qoder_bin_dir.display(),
        env::var("PATH").unwrap_or_default()
    );
    let mut worker = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .arg("plane-worker")
        .arg("--hub")
        .arg(gw.base_url())
        .arg("--plane")
        .arg("c_qoder")
        .arg("--key")
        .arg(&gw.key)
        .arg("--dir")
        .arg(&worker_state)
        .args(["--harness", "qoder", "--workspace"])
        .arg(&c_workspace)
        .args(["--idle-timeout-secs", "1"])
        .env("PATH", path_env)
        .env("HOME", &fake_home)
        .env("C12_QODER_PROBE", &probe_path)
        .env("C12_QODER_SPAWN", &cold_spawn_path)
        .env("C12_QODER_STOP", &cold_stop_path)
        .env("QODER_TEST_LEAK", "leak")
        .env("__QODER_INTERNAL", "internal")
        .env_remove("MOLTEN_QODER_ELECTRON_BIN")
        .env_remove("MOLTEN_QODER_WORKER_JS")
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(worker_stderr))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn qoder plane-worker");
    let registered = wait_until(|| fabric.has_live_worker("c_qoder"), Duration::from_secs(5)).await;
    assert!(
        registered,
        "qoder plane-worker must register; stderr: {}",
        fs::read_to_string(&worker_stderr_path).unwrap_or_default()
    );
    assert!(!probe_path.exists(), "qoder cold worker must stay cold");
    assert_eq!(
        count_log_lines(&cold_spawn_path),
        0,
        "qoder cold registration must spawn zero CLI processes"
    );

    let read_reply = plane_mcp_http_tool_call(
        &client,
        &gw,
        "c_qoder",
        None,
        "Read",
        json!({ "file_path": "hello.txt" }),
    )
    .await;
    assert_eq!(
        read_reply["result"]["isError"],
        json!(false),
        "qoder cold read failed: {read_reply}"
    );
    assert_eq!(
        read_reply["result"]["content"][0]["text"],
        json!("read:hello from workspace")
    );
    assert_eq!(count_log_lines(&cold_spawn_path), 1);
    let probe: Value =
        serde_json::from_str(&fs::read_to_string(&probe_path).expect("read qoder probe"))
            .expect("parse qoder probe");
    let config_dir = probe["config_dir"]
        .as_str()
        .expect("probe config_dir")
        .to_string();
    let dir_name = Path::new(&config_dir)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    assert!(
        dir_name.starts_with("molten-qoder-cold-"),
        "unexpected ephemeral config dir: {config_dir}"
    );
    assert!(
        Path::new(&config_dir).is_dir(),
        "ephemeral config dir must exist while warm"
    );
    let probe_argv = c12_json_argv_list(&probe);
    assert_eq!(
        argv_flag_value(&probe_argv, "--config-dir"),
        Some(config_dir.as_str()),
        "probe_argv={probe_argv:?}"
    );
    assert_eq!(
        argv_flag_value(&probe_argv, "-m"),
        Some("qoder-custom-molten-cold/molten-exec"),
        "probe_argv={probe_argv:?}"
    );
    assert_eq!(
        argv_flag_value(&probe_argv, "--disallowed-tools"),
        Some("WebSearch,WebFetch,ImageSearch"),
        "probe_argv={probe_argv:?}"
    );
    assert_eq!(probe["provider_id"], json!("qoder-custom-molten-cold"));
    assert_eq!(probe["model_id"], json!("molten-exec"));
    let base_url = probe["base_url"].as_str().unwrap_or("");
    assert!(
        base_url.starts_with("http://127.0.0.1:") && base_url.ends_with("/v1"),
        "qoder cold loopback baseUrl: {base_url}"
    );
    assert_eq!(probe["qoder_test_leak"], json!(false));
    assert_eq!(probe["double_qoder_internal"], json!(false));
    assert_eq!(probe["molten_qoder_config_dir"], json!(config_dir));
    let settings_path = Path::new(&config_dir).join("settings.json");
    let settings_json: Value =
        serde_json::from_str(&fs::read_to_string(&settings_path).expect("read cold settings"))
            .expect("parse cold settings");
    assert_eq!(
        settings_json["providers"]["qoder-custom-molten-cold"]["baseUrl"],
        json!(base_url)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        assert_eq!(
            fs::read_link(Path::new(&config_dir).join(".auth")).expect("read .auth symlink"),
            fake_home.join(".qoder/.auth")
        );
        assert_eq!(
            fs::metadata(&config_dir)
                .expect("stat ephemeral config dir")
                .permissions()
                .mode()
                & 0o777,
            0o700,
            "ephemeral config dir must be 0700"
        );
        assert_eq!(
            fs::metadata(&settings_path)
                .expect("stat cold settings")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "ephemeral settings.json must be 0600"
        );
    }
    let cleaned = wait_until(|| !Path::new(&config_dir).exists(), Duration::from_secs(4)).await;
    assert!(
        cleaned,
        "ephemeral qoder config dir must be removed after idle reap: {config_dir}"
    );
    let stopped = fs::read_to_string(&cold_stop_path).unwrap_or_default();
    assert!(
        stopped.contains("done"),
        "qoder cold CLI must receive graceful stop: {stopped:?}"
    );
    assert_eq!(
        count_log_lines(&cold_spawn_path),
        1,
        "idle reap must not spawn a second qoder CLI"
    );

    c12_kill_child(&mut worker).await;
    gw.stop().await;
}

// ---------------------------------------------------------------------------
// C13: Mobile zero-config usability & stability end-to-end contracts
// ---------------------------------------------------------------------------

const C13_KEY: &str = "molten-c13-key";

const C13_FAKE_QODER_PREEMPT_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import sys
import time

prompt = sys.stdin.read()
entered_path = os.environ.get("C13_ENTERED_FILE", "")
release_path = os.environ.get("C13_RELEASE_FILE", "")

if "HOLD_TURN" in prompt:
    if entered_path:
        with open(entered_path, "w", encoding="utf-8") as handle:
            handle.write("entered\n")
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        if release_path and os.path.exists(release_path):
            break
        time.sleep(0.05)
    text = "released hold turn"
elif "PREEMPT_TURN" in prompt:
    text = "hello from preemptor"
else:
    text = "hello from c13 qoder"

sys.stdout.write(json.dumps({
    "type": "stream_event",
    "event": {"delta": {"type": "text_delta", "text": text}},
}) + "\n")
sys.stdout.write(json.dumps({
    "type": "result",
    "result": text,
    "is_error": False,
    "usage": {"input_tokens": 5, "output_tokens": 3},
}) + "\n")
sys.stdout.flush()
"##;

fn c13_free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("ephemeral local addr").port()
}

fn c13_spawn_molten_serve(
    hub_state: &Path,
    cfg_path: &Path,
    stderr_path: &Path,
    extra_envs: &[(&str, &Path)],
) -> tokio::process::Child {
    let stderr = fs::File::create(stderr_path).expect("create serve stderr log");
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"));
    cmd.args([
        "serve",
        "--dir",
        hub_state.to_str().expect("hub state dir"),
        "--config",
        cfg_path.to_str().expect("config path"),
    ])
    .env_remove("MOLTEN_CONFIG")
    .env_remove("BRIDGE_CONFIG")
    .env_remove("MOLTEN_QODER_ELECTRON_BIN")
    .env_remove("MOLTEN_QODER_WORKER_JS")
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::from(stderr))
    .kill_on_drop(true);
    for (name, path) in extra_envs {
        cmd.env(name, path);
    }
    cmd.spawn().expect("spawn molten serve")
}

async fn c13_get_json(client: &reqwest::Client, url: &str) -> (u16, Value) {
    let resp = client
        .get(url)
        .bearer_auth(C13_KEY)
        .send()
        .await
        .unwrap_or_else(|err| panic!("GET {url} failed: {err}"));
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    (status, body)
}

async fn c13_wait_plane_worker(
    client: &reqwest::Client,
    hub_base: &str,
    plane: &str,
    timeout: Duration,
) -> bool {
    let url = format!("{hub_base}/v1/planes");
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(resp) = client.get(&url).bearer_auth(C13_KEY).send().await
            && resp.status().is_success()
            && let Ok(body) = resp.json::<Value>().await
            && body["planes"].as_array().is_some_and(|planes| {
                planes.iter().any(|row| {
                    row["id"].as_str() == Some(plane)
                        && row["workers"].as_u64().is_some_and(|count| count >= 1)
                })
            })
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn c13_post_plane_mcp(
    client: &reqwest::Client,
    hub_base: &str,
    plane: &str,
    payload: Value,
) -> (u16, Value) {
    let url = format!("{hub_base}/v1/planes/{plane}/mcp");
    let resp = client
        .post(&url)
        .bearer_auth(C13_KEY)
        .json(&payload)
        .send()
        .await
        .unwrap_or_else(|err| panic!("POST {url} failed: {err}"));
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    (status, body)
}

#[tokio::test]
async fn c13_mobile_zero_config_usability_and_stability_empty_latest_and_409_preempt() {
    use molten_core::config::ClaudeDriverConfig;

    if !python_available() {
        return;
    }
    let tmp = tempdir().expect("tempdir");
    let hub_state = tmp.path().join("hub_state");
    fs::create_dir_all(&hub_state).expect("create hub_state");
    let script_path = tmp.path().join("fake_qoder_preempt.py");
    fs::write(&script_path, C13_FAKE_QODER_PREEMPT_SCRIPT).expect("write fake qoder script");
    chmod_executable(&script_path);
    let entered_file = tmp.path().join("hold_entered.flag");
    let release_file = tmp.path().join("hold_release.flag");
    let serve_stderr_path = tmp.path().join("serve_stderr.log");

    let port = c13_free_port();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port,
        key: C13_KEY.to_string(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "qoder".into(),
        execution_planes: vec![c12_plane_spec("c_alpha")],
        ..Default::default()
    };
    cfg.qoder = ClaudeDriverConfig {
        bin: script_path.to_string_lossy().into_owned(),
        models: vec!["ultimate".to_string()],
        ..ClaudeDriverConfig::qoder_default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;
    cfg.acp.mcp_ready_wait_ms = Some(0);
    cfg.acp.mcp_ready_retries = 0;

    let cfg_path = tmp.path().join("serve_config.json");
    fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&cfg).expect("serialize serve config"),
    )
    .expect("write serve config");

    let mut serve = c13_spawn_molten_serve(
        &hub_state,
        &cfg_path,
        &serve_stderr_path,
        &[
            ("C13_ENTERED_FILE", &entered_file),
            ("C13_RELEASE_FILE", &release_file),
        ],
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let hub_base = format!("http://127.0.0.1:{port}");
    assert!(
        c12_wait_http_ready(
            &client,
            &format!("{hub_base}/health"),
            Duration::from_secs(5)
        )
        .await,
        "molten serve did not become ready; stderr: {}",
        fs::read_to_string(&serve_stderr_path).unwrap_or_default()
    );

    // 1. Empty BranchBook + /p/c_alpha/s/latest/v1/chat/completions auto-creates and binds c_alpha.
    let first = c12_post_chat(
        &client,
        &format!("{hub_base}/p/c_alpha/s/latest/v1/chat/completions"),
        C13_KEY,
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [{ "role": "user", "content": "seed turn" }]
        }),
    )
    .await;
    assert_eq!(first.status, 200, "first body={}", first.body);
    let sid = first
        .session
        .clone()
        .filter(|s| !s.is_empty())
        .expect("first turn must return x-molten-session-id");
    assert_eq!(first.plane.as_deref(), Some("c_alpha"));

    let (sess_status, sess_doc) =
        c13_get_json(&client, &format!("{hub_base}/v1/sessions/{sid}")).await;
    assert_eq!(sess_status, 200, "session doc={sess_doc}");
    assert_eq!(sess_doc["boundPlane"].as_str(), Some("c_alpha"));
    assert_eq!(sess_doc["effectivePlane"].as_str(), Some("c_alpha"));

    // 2. /s/latest reuses the first session; unknown non-latest ID still returns 404.
    let second = c12_post_chat(
        &client,
        &format!("{hub_base}/s/latest/v1/chat/completions"),
        C13_KEY,
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [
                { "role": "user", "content": "seed turn" },
                { "role": "assistant", "content": "hello from c13 qoder" },
                { "role": "user", "content": "follow up latest" }
            ]
        }),
    )
    .await;
    assert_eq!(second.status, 200, "second body={}", second.body);
    assert_eq!(second.session.as_deref(), Some(sid.as_str()));

    let missing = c12_post_chat(
        &client,
        &format!("{hub_base}/s/nonexistent-id-404/v1/chat/completions"),
        C13_KEY,
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [{ "role": "user", "content": "missing session" }]
        }),
    )
    .await;
    assert_eq!(missing.status, 404, "missing body={}", missing.body);

    // 3. Block turn A in-flight, confirm inFlight == true, then preempt with x-molten-activate: 1.
    let hold_client = client.clone();
    let hold_url = format!("{hub_base}/s/{sid}/v1/chat/completions");
    let turn_a = tokio::spawn(async move {
        c12_post_chat(
            &hold_client,
            &hold_url,
            C13_KEY,
            json!({
                "model": "ultimate",
                "stream": false,
                "messages": [
                    { "role": "user", "content": "seed turn" },
                    { "role": "assistant", "content": "hello from c13 qoder" },
                    { "role": "user", "content": "HOLD_TURN" }
                ]
            }),
        )
        .await
    });

    assert!(
        wait_until(|| entered_file.exists(), Duration::from_secs(4)).await,
        "fake qoder driver did not enter HOLD_TURN"
    );
    let in_flight_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut saw_in_flight = false;
    while tokio::time::Instant::now() < in_flight_deadline {
        let (st, doc) = c13_get_json(&client, &format!("{hub_base}/v1/sessions/{sid}")).await;
        if st == 200 && doc["inFlight"] == json!(true) {
            saw_in_flight = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_in_flight, "expected inFlight == true during HOLD_TURN");

    let resp_b = client
        .post(format!("{hub_base}/s/{sid}/v1/chat/completions"))
        .bearer_auth(C13_KEY)
        .header("x-molten-activate", "1")
        .json(&json!({
            "model": "ultimate",
            "stream": false,
            "messages": [
                { "role": "user", "content": "seed turn" },
                { "role": "assistant", "content": "hello from c13 qoder" },
                { "role": "user", "content": "PREEMPT_TURN" }
            ]
        }))
        .send()
        .await
        .expect("preempt turn B send");
    let status_b = resp_b.status().as_u16();
    let body_b = resp_b.json::<Value>().await.unwrap_or_else(|_| json!({}));
    assert_eq!(status_b, 200, "preemptor B body={body_b}");
    assert_eq!(
        body_b["choices"][0]["message"]["content"],
        json!("hello from preemptor")
    );

    let reply_a = tokio::time::timeout(Duration::from_secs(5), turn_a)
        .await
        .expect("displaced turn A did not return promptly")
        .expect("turn A join");
    let body_a_text = reply_a.body.to_string();
    assert_eq!(reply_a.status, 409, "displaced turn A body={body_a_text}");
    assert!(
        body_a_text.contains("session_preempted"),
        "expected session_preempted in displaced turn A body={body_a_text}"
    );
    assert!(
        !body_a_text.contains("turn dropped"),
        "displaced turn A must not report turn dropped: {body_a_text}"
    );

    let (after_status, after_doc) =
        c13_get_json(&client, &format!("{hub_base}/v1/sessions/{sid}")).await;
    assert_eq!(after_status, 200, "after doc={after_doc}");
    assert_eq!(
        after_doc["inFlight"],
        json!(false),
        "expected inFlight == false after preemption: {after_doc}"
    );

    let _ = fs::write(&release_file, "release\n");
    c12_kill_child(&mut serve).await;
}

#[tokio::test]
async fn c13_mobile_zero_config_usability_and_stability_cold_worker_tools_list_and_fast_fail() {
    if !python_available() {
        return;
    }
    let tmp = tempdir().expect("tempdir");
    let hub_state = tmp.path().join("hub_state");
    let worker_cold_state = tmp.path().join("worker_cold_state");
    let worker_fail_state = tmp.path().join("worker_fail_state");
    let workspace = tmp.path().join("workspace");
    for dir in [
        &hub_state,
        &worker_cold_state,
        &worker_fail_state,
        &workspace,
    ] {
        fs::create_dir_all(dir).expect("create dir");
    }
    let fake_harness = tmp.path().join("fake_harness_cli.py");
    write_fake_harness_cli(&fake_harness);
    let spawn_log = tmp.path().join("cold_spawns.log");
    let stop_log = tmp.path().join("cold_stops.log");
    let calls_log = tmp.path().join("cold_calls.log");
    let cold_stderr = tmp.path().join("worker_cold_stderr.log");
    let fail_stderr = tmp.path().join("worker_fail_stderr.log");
    let serve_stderr = tmp.path().join("serve_stderr.log");

    let port = c13_free_port();
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port,
        key: C13_KEY.to_string(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "qoder".into(),
        execution_planes: vec![c12_plane_spec("c_cold"), c12_plane_spec("c_fail")],
        ..Default::default()
    };
    cfg.features.multi_plane = true;
    cfg.features.distributed_fabric = true;
    let cfg_path = tmp.path().join("serve_config.json");
    fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&cfg).expect("serialize config"),
    )
    .expect("write config");

    let mut serve = c13_spawn_molten_serve(&hub_state, &cfg_path, &serve_stderr, &[]);
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let hub_base = format!("http://127.0.0.1:{port}");
    assert!(
        c12_wait_http_ready(
            &client,
            &format!("{hub_base}/health"),
            Duration::from_secs(5)
        )
        .await,
        "molten serve did not become ready; stderr: {}",
        fs::read_to_string(&serve_stderr).unwrap_or_default()
    );

    // 1. Cold worker registers with empty tools and zero subprocesses; initialize stays cold;
    //    first tools/list wakes once; second tools/list hits cache without respawning.
    let mut cold_worker = c12_spawn_custom_plane_worker(
        &hub_base,
        C13_KEY,
        "c_cold",
        &worker_cold_state,
        &workspace,
        &fake_harness,
        &spawn_log,
        &stop_log,
        &calls_log,
        &cold_stderr,
    );
    assert!(
        c13_wait_plane_worker(&client, &hub_base, "c_cold", Duration::from_secs(5)).await,
        "cold worker did not register; stderr: {}",
        fs::read_to_string(&cold_stderr).unwrap_or_default()
    );
    assert_eq!(
        count_log_lines(&spawn_log),
        0,
        "cold worker registration must spawn zero subprocesses"
    );

    let (init_status, init_body) = c13_post_plane_mcp(
        &client,
        &hub_base,
        "c_cold",
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05" }
        }),
    )
    .await;
    assert_eq!(init_status, 200, "initialize body={init_body}");
    assert!(init_body["result"]["serverInfo"]["name"].is_string());
    assert_eq!(
        count_log_lines(&spawn_log),
        0,
        "initialize must not wake cold harness"
    );

    let (list1_status, list1_body) = c13_post_plane_mcp(
        &client,
        &hub_base,
        "c_cold",
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(list1_status, 200, "tools/list #1 body={list1_body}");
    let names1 = tool_names_from_list(&list1_body["result"]);
    assert!(
        !names1.is_empty() && names1.contains(&"Read".to_string()),
        "expected discovered tools on first tools/list: {list1_body}"
    );
    assert_eq!(
        count_log_lines(&spawn_log),
        1,
        "first tools/list must cold-start harness exactly once"
    );

    let (list2_status, list2_body) = c13_post_plane_mcp(
        &client,
        &hub_base,
        "c_cold",
        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(list2_status, 200, "tools/list #2 body={list2_body}");
    let names2 = tool_names_from_list(&list2_body["result"]);
    assert_eq!(names2, names1);
    assert_eq!(
        count_log_lines(&spawn_log),
        1,
        "second tools/list must hit cache without respawning"
    );

    // 2. Early-exit worker fails fast (< 4s) on first tools/list with readable hint.
    let fail_stderr_file = fs::File::create(&fail_stderr).expect("create fail stderr log");
    let mut fail_worker = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .arg("plane-worker")
        .arg("--hub")
        .arg(&hub_base)
        .arg("--plane")
        .arg("c_fail")
        .arg("--key")
        .arg(C13_KEY)
        .args(["--idle-timeout-secs", "30"])
        .arg("--dir")
        .arg(&worker_fail_state)
        .args(["--harness", "custom", "--workspace"])
        .arg(&workspace)
        .arg("--harness-cmd")
        .arg("sh")
        .arg("-c")
        .arg("echo \"External Provider is not enabled for the current user.\" >&2; exit 1")
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(fail_stderr_file))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn fail worker");
    assert!(
        c13_wait_plane_worker(&client, &hub_base, "c_fail", Duration::from_secs(5)).await,
        "fail worker did not register; stderr: {}",
        fs::read_to_string(&fail_stderr).unwrap_or_default()
    );

    let started = tokio::time::Instant::now();
    let (fail_status, fail_body) = c13_post_plane_mcp(
        &client,
        &hub_base,
        "c_fail",
        json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
    )
    .await;
    let elapsed = started.elapsed();
    assert_eq!(fail_status, 200, "fail tools/list body={fail_body}");
    assert!(
        elapsed < Duration::from_secs(4),
        "early-exit tools/list must fail fast (< 4s), took {elapsed:?}"
    );
    assert_eq!(
        fail_body["error"]["code"],
        json!(-32603),
        "body={fail_body}"
    );
    let err_msg = fail_body["error"]["message"].as_str().unwrap_or("");
    assert!(
        err_msg.contains("External Provider is not enabled"),
        "missing stderr reason in error: {err_msg}"
    );
    assert!(
        err_msg.contains("--harness dsh"),
        "missing actionable remediation hint in error: {err_msg}"
    );

    c12_kill_child(&mut fail_worker).await;
    c12_kill_child(&mut cold_worker).await;
    c12_kill_child(&mut serve).await;
}

#[tokio::test]
async fn c13_mobile_zero_config_usability_and_stability_connect_up_and_resilient_bridge() {
    let tmp = tempdir().expect("tempdir");
    let fake_home = tmp.path().join("fake_home");
    let qdir = tmp.path().join("qoder_dir");
    let ws = tmp.path().join("ws");
    let ddir = tmp.path().join("custom_dsh_home");
    let up_state = tmp.path().join("up_state");
    let up_qdir = tmp.path().join("up_qoder_dir");
    let up_ws = tmp.path().join("up_ws");
    let bridge_state = tmp.path().join("bridge_state");
    for dir in [&fake_home, &qdir, &ws, &up_ws, &bridge_state] {
        fs::create_dir_all(dir).expect("create dir");
    }

    let unused_port = c13_free_port();
    let unused_hub = format!("http://127.0.0.1:{unused_port}");

    // 1. molten connect qoder merges settings.json, mcp.json, activate.md, and workspace .mcp.json.
    fs::write(
        qdir.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "keepField": "stay",
            "providers": {
                "keep-provider": { "id": "keep-provider" }
            },
            "mcpServers": {
                "keep-server": { "command": "true", "args": [] }
            }
        }))
        .expect("serialize seed settings"),
    )
    .expect("write seed settings");
    fs::write(
        ws.join(".mcp.json"),
        serde_json::to_string_pretty(&json!({
            "keepWs": true,
            "mcpServers": {
                "keep-ws-server": { "command": "true", "args": [] }
            }
        }))
        .expect("serialize seed ws mcp"),
    )
    .expect("write seed ws mcp");

    let qoder_out = Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["connect", "qoder"])
        .args(["--hub", &unused_hub])
        .args(["--key", C13_KEY])
        .args(["--plane", "c_mobile"])
        .arg("--client-dir")
        .arg(&qdir)
        .arg("--workspace")
        .arg(&ws)
        .env("HOME", &fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .output()
        .expect("run molten connect qoder");
    assert!(
        qoder_out.status.success(),
        "connect qoder failed: stdout={} stderr={}",
        String::from_utf8_lossy(&qoder_out.stdout),
        String::from_utf8_lossy(&qoder_out.stderr)
    );

    let q_settings: Value = serde_json::from_str(
        &fs::read_to_string(qdir.join("settings.json")).expect("read qoder settings"),
    )
    .expect("parse qoder settings");
    assert_eq!(q_settings["keepField"], json!("stay"));
    assert!(q_settings["providers"]["keep-provider"].is_object());
    assert!(q_settings["mcpServers"]["keep-server"].is_object());
    assert!(q_settings["mcpServers"]["molten_control"].is_object());
    assert!(q_settings["mcpServers"]["c_mobile"].is_object());
    let q_provider = &q_settings["providers"]["qoder-custom-molten"];
    assert_eq!(q_provider["type"], json!("openai-compatible"));
    assert_eq!(q_provider["authType"], json!("bearer"));
    assert_eq!(q_provider["model"], json!("auto"));
    assert_eq!(
        q_provider["baseUrl"],
        json!(format!("{unused_hub}/p/c_mobile/s/latest/v1"))
    );
    let q_models = q_provider["models"].as_array().expect("qoder models array");
    assert!(!q_models.is_empty());
    for model in q_models {
        assert!(model["model"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(model["displayName"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(
            model["contextWindow"]
                .as_u64()
                .is_some_and(|window| window > 0)
        );
    }

    let q_mcp: Value =
        serde_json::from_str(&fs::read_to_string(qdir.join("mcp.json")).expect("read qoder mcp"))
            .expect("parse qoder mcp");
    assert!(q_mcp["mcpServers"]["molten_control"].is_object());
    assert!(q_mcp["mcpServers"]["c_mobile"].is_object());
    let q_activate = fs::read_to_string(qdir.join("commands/activate.md"))
        .expect("read qoder commands/activate.md");
    assert!(q_activate.contains("<molten-activate/>"));

    let ws_mcp: Value =
        serde_json::from_str(&fs::read_to_string(ws.join(".mcp.json")).expect("read ws .mcp.json"))
            .expect("parse ws .mcp.json");
    assert_eq!(ws_mcp["keepWs"], json!(true));
    assert!(ws_mcp["mcpServers"]["keep-ws-server"].is_object());
    assert!(ws_mcp["mcpServers"]["molten_control"].is_object());
    assert!(ws_mcp["mcpServers"]["c_mobile"].is_object());

    // 2. molten connect dsh respects DSH_HOME and writes molten.patch.yml + molten.env.
    let dsh_out = Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["connect", "dsh"])
        .args(["--hub", &unused_hub])
        .args(["--key", C13_KEY])
        .args(["--plane", "c_mobile"])
        .env("HOME", &fake_home)
        .env("DSH_HOME", &ddir)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .output()
        .expect("run molten connect dsh");
    assert!(
        dsh_out.status.success(),
        "connect dsh failed: stdout={} stderr={}",
        String::from_utf8_lossy(&dsh_out.stdout),
        String::from_utf8_lossy(&dsh_out.stderr)
    );
    let patch_text =
        fs::read_to_string(ddir.join("molten.patch.yml")).expect("read molten.patch.yml");
    assert!(patch_text.contains("- id: llm-pi-ai"));
    assert!(patch_text.contains("name: \"@deepseek-ai/dsh-llm-pi-ai\""));
    assert!(!patch_text.contains("- id: \"@deepseek-ai/dsh-llm-pi-ai\""));
    assert!(patch_text.contains("- id: agent-default-model"));
    assert!(patch_text.contains("name: \"@deepseek-ai/dsh-agent-default-model\""));
    assert!(patch_text.contains("- id: auxiliary-model"));
    assert!(patch_text.contains("- id: session-title-llm"));
    assert!(patch_text.contains("disabled: true"));
    assert!(patch_text.contains("contextWindow: 128000"));
    assert!(patch_text.contains("input: [text]"));
    assert!(patch_text.contains("- insert:"));
    assert!(patch_text.contains("name: \"@deepseek-ai/dsh-mcp-client\""));
    assert!(patch_text.contains("serverName: molten_control"));
    assert!(patch_text.contains("control-mcp"));
    assert!(patch_text.contains("plane-mcp"));
    let env_text = fs::read_to_string(ddir.join("molten.env")).expect("read molten.env");
    assert!(env_text.contains(&format!("MOLTEN_API_KEY={C13_KEY}")));

    // 3. molten up --dry-run --json bootstraps config.toml with real key + features and wires client.
    let up_port = c13_free_port();
    let up_out = Command::new(env!("CARGO_BIN_EXE_molten"))
        .arg("up")
        .arg("--dir")
        .arg(&up_state)
        .args(["--plane", "c_mobile"])
        .arg("--workspace")
        .arg(&up_ws)
        .args(["--client", "qoder"])
        .arg("--client-dir")
        .arg(&up_qdir)
        .args(["--host", "127.0.0.1"])
        .args(["--port", &up_port.to_string()])
        .args(["--dry-run", "--json"])
        .env("HOME", &fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .output()
        .expect("run molten up --dry-run --json");
    assert!(
        up_out.status.success(),
        "molten up failed: stdout={} stderr={}",
        String::from_utf8_lossy(&up_out.stdout),
        String::from_utf8_lossy(&up_out.stderr)
    );
    let up_json: Value = serde_json::from_slice(&up_out.stdout).expect("parse molten up json");
    assert_eq!(up_json["plane"], json!("c_mobile"));
    assert_eq!(up_json["dryRun"], json!(true));
    assert_eq!(up_json["configBootstrapped"], json!(true));
    assert_eq!(
        up_json["hubUrl"],
        json!(format!("http://127.0.0.1:{up_port}"))
    );
    let up_cfg_path = PathBuf::from(up_json["configPath"].as_str().expect("up configPath"));
    assert!(
        up_cfg_path.ends_with("config.toml") && up_cfg_path.is_file(),
        "unexpected up configPath: {}",
        up_cfg_path.display()
    );
    let up_cfg = MoltenConfig::load_from_path(&up_cfg_path).expect("load up config.toml");
    assert!(!up_cfg.key.is_empty() && up_cfg.key != "CHANGE_ME");
    assert!(up_cfg.features.multi_plane);
    assert!(up_cfg.features.distributed_fabric);
    assert!(up_cfg.features.syscall_interceptors);
    assert!(up_cfg.features.vault_redaction);
    assert!(up_qdir.join("settings.json").is_file());
    assert!(up_qdir.join("mcp.json").is_file());
    assert!(up_qdir.join("commands/activate.md").is_file());
    assert!(up_ws.join(".mcp.json").is_file());

    // 4. control-mcp retries across delayed hub startup and returns valid non-empty tools/list.
    let bridge_port = c13_free_port();
    let bridge_hub = format!("http://127.0.0.1:{bridge_port}");
    let bridge_cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: bridge_port,
        key: C13_KEY.to_string(),
        min_interval_ms: 0,
        jitter_ms: 0,
        upstream: "qoder".into(),
        ..Default::default()
    };
    let bridge_cfg_path = tmp.path().join("bridge_serve_config.json");
    fs::write(
        &bridge_cfg_path,
        serde_json::to_string_pretty(&bridge_cfg).expect("serialize bridge config"),
    )
    .expect("write bridge config");
    let bridge_stderr = tmp.path().join("bridge_serve_stderr.log");

    let mut bridge = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["control-mcp", "--hub", &bridge_hub, "--key", C13_KEY])
        .env("MOLTEN_MCP_BRIDGE_RETRY_MS", "4000")
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn molten control-mcp");
    let mut stdin = bridge.stdin.take().expect("bridge stdin");
    tokio::io::AsyncWriteExt::write_all(
        &mut stdin,
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}\n",
    )
    .await
    .expect("write tools/list to control-mcp");
    tokio::io::AsyncWriteExt::flush(&mut stdin)
        .await
        .expect("flush control-mcp stdin");
    drop(stdin);

    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut bridge_serve =
        c13_spawn_molten_serve(&bridge_state, &bridge_cfg_path, &bridge_stderr, &[]);

    let bridge_output = tokio::time::timeout(Duration::from_secs(6), bridge.wait_with_output())
        .await
        .expect("control-mcp did not finish within retry window")
        .expect("wait control-mcp");
    assert!(
        bridge_output.status.success(),
        "control-mcp failed: stderr={}",
        String::from_utf8_lossy(&bridge_output.stderr)
    );
    let stdout_text = String::from_utf8_lossy(&bridge_output.stdout);
    let first_line = stdout_text
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or_else(|| {
            panic!(
                "control-mcp produced empty stdout; bridge_serve stderr={}",
                fs::read_to_string(&bridge_stderr).unwrap_or_default()
            )
        });
    let reply: Value = serde_json::from_str(first_line).expect("parse control-mcp reply");
    assert_eq!(reply["id"], json!(1), "reply={reply}");
    let tools = reply["result"]["tools"]
        .as_array()
        .expect("control-mcp tools array");
    assert!(
        !tools.is_empty(),
        "expected non-empty control tools after retry recovery: {reply}"
    );

    c12_kill_child(&mut bridge_serve).await;
}
