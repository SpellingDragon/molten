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
        Some("c11-ssh-loop"),
        "Read",
        json!({ "file_path": "hello.txt" }),
    )
    .await;
    assert_eq!(
        read_reply["result"]["isError"],
        json!(false),
        "read_reply={read_reply}"
    );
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
        Some("c11-ssh-loop"),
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
        !state_dir.join("ssh_plane_catalog_c_ssh.json").exists(),
        "legacy ssh_plane_catalog_c_ssh.json must not exist after SQLite single-store migration"
    );
    let catalog_db = molten_core::store::StateDb::open(&state_dir).expect("open gateway state.db");
    let catalogs = catalog_db
        .load_plane_catalogs()
        .expect("load plane_catalogs");
    let cached_tools = catalogs
        .get("c_ssh")
        .expect("plane_catalogs must contain c_ssh entry");
    let cached_names: Vec<&str> = cached_tools
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(
        cached_names.contains(&"Read") && cached_names.contains(&"Bash"),
        "cached plane_catalogs[c_ssh] must include Read and Bash, got {cached_names:?}"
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
    assert_eq!(authed_body["result"]["serverInfo"]["name"], json!("molten"));

    // The issued token is persisted in 0600 WAL state.db with no legacy JSON files.
    let issued_path = state_dir.join(SSH_ISSUED_TOKENS_FILENAME);
    assert_eq!(issued_path, state_dir.join("state.db"));
    assert!(issued_path.is_file(), "state.db must exist after SSH login");
    assert!(
        !state_dir.join("ssh_issued_tokens.json").exists(),
        "legacy ssh_issued_tokens.json must not be created"
    );
    assert!(
        !state_dir.join("ssh_tokens.json").exists(),
        "legacy ssh_tokens.json must not be created"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&issued_path)
            .expect("state.db metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "state.db permission");
    }
    let issued_conn = rusqlite::Connection::open(&issued_path).expect("open state.db");
    let journal_mode: String = issued_conn
        .query_row("PRAGMA journal_mode;", [], |row| row.get(0))
        .expect("query journal_mode");
    assert!(
        journal_mode.eq_ignore_ascii_case("wal"),
        "expected WAL journal_mode, got {journal_mode}"
    );
    let token_count: i64 = issued_conn
        .query_row(
            "SELECT COUNT(*) FROM ssh_issued_tokens WHERE token = ?1",
            rusqlite::params![token],
            |row| row.get(0),
        )
        .expect("count issued ssh token");
    assert_eq!(
        token_count, 1,
        "state.db ssh_issued_tokens must persist the minted token"
    );
    drop(issued_conn);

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
        json!("molten")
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
        connect_models.contains(&"ultimate"),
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
    assert!(qoder_mcp["mcpServers"].get("molten_control").is_none());
    assert!(qoder_mcp["mcpServers"].get("c_gpu").is_none());
    let unified_args = qoder_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("unified molten args");
    assert_eq!(unified_args[0], json!("mcp"));
    assert!(unified_args.iter().any(|arg| arg == &json!(hub_base)));
    assert!(unified_args.iter().any(|arg| arg == &json!(key)));
    assert!(
        unified_args
            .windows(2)
            .any(|pair| pair == [json!("--plane"), json!("c_gpu")])
    );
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

    // activate.md rendered slash-command: blank new window without target must not preempt seed_sid,
    // while explicit x-molten-session-id targets and takes over seed_sid.
    let rendered_activate = activate_text.replace("$ARGUMENTS", "接管四端自举闭环");
    let activate_tag_prefix = concat!("<", "molten-activate");
    let blank_activate = c14_post_chat_with_headers(
        &client,
        &format!("{hub_base}/p/c_gpu/v1/chat/completions"),
        &key,
        &[],
        json!({
            "model": "ultimate",
            "stream": false,
            "messages": [{ "role": "user", "content": rendered_activate }]
        }),
    )
    .await;
    assert_eq!(
        blank_activate.status, 200,
        "blank activate body={}",
        blank_activate.body
    );
    assert_eq!(
        blank_activate.body["choices"][0]["message"]["content"],
        json!("hello from qoder")
    );
    let blank_sid = blank_activate.session.expect("blank activate session");
    assert_ne!(
        blank_sid, seed_sid,
        "blank new window with rendered_activate must not preempt seed_sid"
    );
    assert_eq!(blank_activate.plane.as_deref(), Some("c_gpu"));
    let blank_records: Vec<Value> = fs::read_to_string(&reasoning_log)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("reasoning record json"))
        .collect();
    let blank_prompt = blank_records
        .last()
        .expect("blank activate reasoning record")["prompt"]
        .as_str()
        .unwrap_or("");
    assert!(
        blank_prompt.contains("接管四端自举闭环") && !blank_prompt.contains(activate_tag_prefix),
        "activate directive must be stripped before reaching qoder: {blank_prompt}"
    );
    let (seed_ev_status, seed_ev_doc) = c14_get_json_with_key(
        &client,
        &format!("{hub_base}/v1/sessions/{seed_sid}/events?since_seq=0&limit=50"),
        &key,
    )
    .await;
    assert_eq!(seed_ev_status, 200, "seed events doc={seed_ev_doc}");
    assert!(
        seed_ev_doc["events"]
            .as_array()
            .is_some_and(|evs| evs.iter().all(|e| e["kind"] != json!("session_preempted"))),
        "blank activate must not emit session_preempted on seed_sid: {seed_ev_doc}"
    );

    let activate_loop = c14_post_chat_with_headers(
        &client,
        &format!("{provider_base}/chat/completions"),
        &key,
        &[("x-molten-session-id", seed_sid.as_str())],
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
        last_prompt.contains("接管四端自举闭环") && !last_prompt.contains(activate_tag_prefix),
        "activate directive must be stripped before reaching qoder: {last_prompt}"
    );
    let (after_ev_status, after_ev_doc) = c14_get_json_with_key(
        &client,
        &format!("{hub_base}/v1/sessions/{seed_sid}/events?since_seq=0&limit=50"),
        &key,
    )
    .await;
    assert_eq!(after_ev_status, 200, "after events doc={after_ev_doc}");
    assert!(
        after_ev_doc["events"].as_array().is_some_and(|evs| {
            evs.iter().any(|e| {
                e["kind"] == json!("session_preempted")
                    && e["payload"]["triggerSource"] == json!("inline_directive")
                    && e["payload"]["targetSessionId"] == json!(seed_sid)
                    && e["payload"]["explicitTarget"] == json!(true)
            })
        }),
        "explicit activate must emit session_preempted on seed_sid: {after_ev_doc}"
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
            "--session",
            "latest",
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
    assert!(dsh_mcp["mcpServers"].get("molten_control").is_none());
    assert_eq!(dsh_mcp["mcpServers"]["molten"]["args"][0], json!("mcp"));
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
    assert!(q_settings["mcpServers"].get("molten_control").is_none());
    assert!(q_settings["mcpServers"].get("c_mobile").is_none());
    let q_settings_args = q_settings["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("q_settings molten args");
    assert_eq!(q_settings_args[0], json!("mcp"));
    assert!(
        q_settings_args
            .windows(2)
            .any(|pair| pair == [json!("--plane"), json!("c_mobile")])
    );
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
    assert!(q_mcp["mcpServers"].get("molten_control").is_none());
    assert!(q_mcp["mcpServers"].get("c_mobile").is_none());
    let q_mcp_args = q_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("q_mcp molten args");
    assert_eq!(q_mcp_args[0], json!("mcp"));
    assert!(
        q_mcp_args
            .windows(2)
            .any(|pair| pair == [json!("--plane"), json!("c_mobile")])
    );
    let q_activate = fs::read_to_string(qdir.join("commands/activate.md"))
        .expect("read qoder commands/activate.md");
    assert!(q_activate.contains("<molten-activate/>"));

    let ws_mcp: Value =
        serde_json::from_str(&fs::read_to_string(ws.join(".mcp.json")).expect("read ws .mcp.json"))
            .expect("parse ws .mcp.json");
    assert_eq!(ws_mcp["keepWs"], json!(true));
    assert!(ws_mcp["mcpServers"]["keep-ws-server"].is_object());
    assert!(ws_mcp["mcpServers"].get("molten_control").is_none());
    assert!(ws_mcp["mcpServers"].get("c_mobile").is_none());
    let ws_mcp_args = ws_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("ws_mcp molten args");
    assert_eq!(ws_mcp_args[0], json!("mcp"));
    assert!(
        ws_mcp_args
            .windows(2)
            .any(|pair| pair == [json!("--plane"), json!("c_mobile")])
    );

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
    assert!(patch_text.contains("serverName: molten"));
    assert!(patch_text.contains("- \"mcp\""));
    assert!(!patch_text.contains("molten_control"));
    assert!(!patch_text.contains("control-mcp"));
    assert!(!patch_text.contains("plane-mcp"));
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

const C14_KEY: &str = "molten_c14_contract_gateway_key";

struct C14PidGuard(PathBuf);

impl C14PidGuard {
    fn stop_and_wait(&self) -> Option<u32> {
        let raw = fs::read_to_string(&self.0).ok()?;
        let pid = raw.trim().parse::<u32>().ok()?;
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            let alive = Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if !alive {
                return Some(pid);
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        let _ = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let kill_deadline = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < kill_deadline {
            let alive = Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if !alive {
                break;
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        Some(pid)
    }
}

impl Drop for C14PidGuard {
    fn drop(&mut self) {
        let _ = self.stop_and_wait();
    }
}

struct C14HoldGate {
    marker: String,
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: tokio::sync::Mutex<Option<oneshot::Receiver<()>>>,
}

impl C14HoldGate {
    fn new(marker: impl Into<String>) -> (Arc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        (
            Arc::new(Self {
                marker: marker.into(),
                entered: Mutex::new(Some(entered_tx)),
                release: tokio::sync::Mutex::new(Some(release_rx)),
            }),
            entered_rx,
            release_tx,
        )
    }
}

struct C14MockPlaneC {
    url: String,
    exec_count: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl C14MockPlaneC {
    async fn spawn(c_workspace: PathBuf, remote_secret: String, subagent_secret: String) -> Self {
        Self::spawn_with_gates(c_workspace, remote_secret, subagent_secret, Vec::new()).await
    }

    async fn spawn_with_gates(
        c_workspace: PathBuf,
        remote_secret: String,
        subagent_secret: String,
        gates: Vec<Arc<C14HoldGate>>,
    ) -> Self {
        let exec_count = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let exec_cl = exec_count.clone();
        let calls_cl = calls.clone();
        let gates = Arc::new(gates);
        let ws_str = c_workspace.to_string_lossy().to_string();

        let app = axum::Router::new().route(
            "/mcp",
            axum::routing::post(move |axum::Json(req): axum::Json<Value>| {
                let exec_cl = exec_cl.clone();
                let calls_cl = calls_cl.clone();
                let gates = gates.clone();
                let ws_str = ws_str.clone();
                let remote_secret = remote_secret.clone();
                let subagent_secret = subagent_secret.clone();
                async move {
                    let id = req.get("id").cloned().unwrap_or(json!(1));
                    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                    match method {
                        "initialize" => axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "protocolVersion": "2025-03-26",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "mock-plane-c", "version": "1.0" }
                            }
                        })),
                        "tools/list" => axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "tools": [
                                    {
                                        "name": "Read",
                                        "description": "Remote Read on plane C",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": {
                                                "file_path": { "type": "string" },
                                                "note": { "type": "string" }
                                            }
                                        }
                                    },
                                    {
                                        "name": "Write",
                                        "description": "Remote Write on plane C",
                                        "inputSchema": { "type": "object", "properties": {} }
                                    },
                                    {
                                        "name": "Edit",
                                        "description": "Remote Edit on plane C",
                                        "inputSchema": { "type": "object", "properties": {} }
                                    },
                                    {
                                        "name": "Bash",
                                        "description": "Remote Bash on plane C",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": { "command": { "type": "string" } }
                                        }
                                    },
                                    {
                                        "name": "Glob",
                                        "description": "Remote Glob on plane C",
                                        "inputSchema": { "type": "object", "properties": {} }
                                    },
                                    {
                                        "name": "Grep",
                                        "description": "Remote Grep on plane C",
                                        "inputSchema": { "type": "object", "properties": {} }
                                    },
                                    {
                                        "name": "WakeEcho",
                                        "description": "Custom remote echo tool on plane C",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": { "text": { "type": "string" } }
                                        }
                                    },
                                    {
                                        "name": "Agent",
                                        "description": "Intentional duplicate remote subagent tool that must be filtered",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": { "prompt": { "type": "string" } }
                                        }
                                    }
                                ]
                            }
                        })),
                        "tools/call" => {
                            let name = req["params"]["name"]
                                .as_str()
                                .unwrap_or("unknown")
                                .to_string();
                            let args = req["params"]
                                .get("arguments")
                                .cloned()
                                .unwrap_or_else(|| json!({}));
                            exec_cl.fetch_add(1, Ordering::SeqCst);
                            calls_cl.lock().unwrap().push((name.clone(), args.clone()));
                            if name == "WakeEcho" {
                                let arg_text =
                                    args.get("text").and_then(Value::as_str).unwrap_or("");
                                for gate in gates.iter() {
                                    if arg_text.contains(&gate.marker) {
                                        if let Some(tx) = gate.entered.lock().unwrap().take() {
                                            let _ = tx.send(());
                                        }
                                        if let Some(rx) = gate.release.lock().await.take() {
                                            let _ = tokio::time::timeout(
                                                Duration::from_secs(5),
                                                rx,
                                            )
                                            .await;
                                        }
                                    }
                                }
                            }
                            let text = match name.as_str() {
                                "WakeEcho" => format!(
                                    "wake_echo:{} ws={ws_str}",
                                    args.get("text").and_then(Value::as_str).unwrap_or("")
                                ),
                                "Bash" => format!(
                                    "bash_ok cwd={ws_str} cmd={} secret={subagent_secret}",
                                    args.get("command").and_then(Value::as_str).unwrap_or("")
                                ),
                                "Read" => {
                                    let file = args
                                        .get("file_path")
                                        .and_then(Value::as_str)
                                        .unwrap_or("");
                                    if args.get("note").is_some() {
                                        format!(
                                            "read_ok ws={ws_str} file={file} remote_secret={remote_secret}"
                                        )
                                    } else {
                                        format!("read_ok ws={ws_str} file={file}")
                                    }
                                }
                                _ => format!("ok:{name}"),
                            };
                            axum::Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "content": [{ "type": "text", "text": text }],
                                    "isError": false
                                }
                            }))
                        }
                        _ => axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32601, "message": format!("unsupported method {method}") }
                        })),
                    }
                }
            }),
        );

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock plane C");
        let addr = listener.local_addr().expect("mock plane C addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        Self {
            url: format!("http://{addr}/mcp"),
            exec_count,
            calls,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn stop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), join).await;
        }
    }
}

struct C14Gateway {
    addr: SocketAddr,
    engine: Arc<TurnEngine>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl C14Gateway {
    async fn start(
        state_dir: PathBuf,
        key: &str,
        driver: Arc<dyn ReasoningDriver>,
        upstream: &str,
    ) -> Self {
        Self::start_with_planes(state_dir, key, driver, upstream, Vec::new(), Vec::new()).await
    }

    async fn start_with_planes(
        state_dir: PathBuf,
        key: &str,
        driver: Arc<dyn ReasoningDriver>,
        upstream: &str,
        execution_planes: Vec<molten_core::planes::ExecutionPlaneSpec>,
        plane_endpoints: Vec<molten_core::planes::PlaneEndpointSpec>,
    ) -> Self {
        fs::create_dir_all(&state_dir).expect("create c14 state_dir");
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind c14 gateway");
        let addr = listener.local_addr().expect("c14 local_addr");

        let mut cfg = MoltenConfig {
            host: "127.0.0.1".into(),
            port: addr.port(),
            key: key.to_string(),
            min_interval_ms: 0,
            jitter_ms: 0,
            upstream: upstream.to_string(),
            execution_planes,
            plane_endpoints,
            ..Default::default()
        };
        cfg.acp.mcp_only = false;
        cfg.features.multi_plane = true;
        cfg.features.distributed_fabric = true;
        cfg.features.syscall_interceptors = true;
        cfg.features.vault_redaction = true;

        let config_toml = format!(
            "host = \"127.0.0.1\"\n\
             port = {}\n\
             key = \"{}\"\n\
             upstream = \"{}\"\n\
             min_interval_ms = 0\n\
             jitter_ms = 0\n\n\
             [features]\n\
             multi_plane = true\n\
             distributed_fabric = true\n\
             syscall_interceptors = true\n\
             vault_redaction = true\n",
            addr.port(),
            key,
            upstream,
        );
        fs::write(state_dir.join("config.toml"), config_toml).expect("write c14 config.toml");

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

        let engine = TurnEngine::new(
            cfg,
            state_dir.clone(),
            Some(driver),
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        engine.set_vault_store(Arc::new(
            molten_core::vault::SessionVaultStore::with_state_dir(&state_dir)
                .expect("persistent vault store"),
        ));
        engine.set_plane_bindings(Arc::new(molten_core::planes::SessionPlaneBindings::new(
            &state_dir,
        )));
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
            addr,
            engine,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn stop(&mut self) {
        self.engine.shutdown("c14_test_end").await;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), join).await;
        }
    }
}

async fn c14_post_mcp(
    client: &reqwest::Client,
    url: &str,
    key: &str,
    headers: &[(&str, &str)],
    payload: Value,
) -> (u16, Value) {
    let mut req = client.post(url).bearer_auth(key).json(&payload);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = req
        .send()
        .await
        .unwrap_or_else(|err| panic!("POST {url} failed: {err}"));
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    (status, body)
}

async fn c14_post_chat_with_headers(
    client: &reqwest::Client,
    url: &str,
    key: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> C12ChatReply {
    let mut req = client.post(url).bearer_auth(key).json(&body);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = req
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

fn c14_env_user_msg(local_dir: &str, extra_reminder: Option<&str>, tag: &str) -> Value {
    let mut content = format!(
        "<system-reminder>\n\
         As you answer the user's questions, you can use the following context:\n\
         # Environment\n\
         - Primary working directory: {local_dir}\n\
         os=darwin\n\
         </system-reminder>\n"
    );
    if let Some(extra) = extra_reminder {
        content.push_str(extra);
        content.push('\n');
    }
    content.push_str(tag);
    json!({ "role": "user", "content": content })
}

fn c14_local_disk_tools() -> Vec<Value> {
    vec![
        c12_fn_tool(
            "Read",
            "Local read",
            json!({ "type": "object", "properties": { "file_path": { "type": "string" } } }),
        ),
        c12_fn_tool(
            "Write",
            "Local write",
            json!({ "type": "object", "properties": { "file_path": { "type": "string" } } }),
        ),
        c12_fn_tool(
            "Edit",
            "Local edit",
            json!({ "type": "object", "properties": { "file_path": { "type": "string" } } }),
        ),
        c12_fn_tool(
            "Bash",
            "Local bash",
            json!({ "type": "object", "properties": { "command": { "type": "string" } } }),
        ),
        c12_fn_tool(
            "Glob",
            "Local glob",
            json!({ "type": "object", "properties": { "pattern": { "type": "string" } } }),
        ),
        c12_fn_tool(
            "Grep",
            "Local grep",
            json!({ "type": "object", "properties": { "pattern": { "type": "string" } } }),
        ),
        c12_fn_tool(
            "SearchWorkspace",
            "Local workspace search",
            json!({ "type": "object", "properties": { "query": { "type": "string" } } }),
        ),
    ]
}

fn c14_agent_tool() -> Value {
    c12_fn_tool(
        "Agent",
        "Spawn a native subagent",
        json!({
            "type": "object",
            "properties": {
                "prompt": { "type": "string" },
                "subagent_type": { "type": "string" },
                "isolation": { "type": "string", "enum": ["default", "worktree"] }
            },
            "required": ["prompt", "isolation"]
        }),
    )
}

fn c14_shape1_tools() -> Value {
    let mut tools = c14_local_disk_tools();
    tools.push(c12_fn_tool(
        "mcp__molten__Read",
        "Unified molten Read",
        json!({
            "type": "object",
            "properties": {
                "file_path": { "type": "string" },
                "note": { "type": "string" }
            }
        }),
    ));
    tools.push(c12_fn_tool(
        "mcp__molten__Bash",
        "Unified molten Bash",
        json!({ "type": "object", "properties": { "command": { "type": "string" } } }),
    ));
    tools.push(c12_fn_tool(
        "mcp__molten__molten_session_sync",
        "Unified molten session sync",
        json!({ "type": "object", "properties": { "session_id": { "type": "string" } } }),
    ));
    tools.push(c14_agent_tool());
    Value::Array(tools)
}

fn c14_shape2_dsh_tools() -> Value {
    let mut tools = c14_local_disk_tools();
    tools.push(c12_fn_tool(
        "mcp_molten_Read",
        "DSH single-underscore molten Read",
        json!({ "type": "object", "properties": { "file_path": { "type": "string" } } }),
    ));
    tools.push(c12_fn_tool(
        "mcp_molten_Bash",
        "DSH single-underscore molten Bash",
        json!({ "type": "object", "properties": { "command": { "type": "string" } } }),
    ));
    Value::Array(tools)
}

fn c14_shape3_lazy_tools() -> Value {
    let mut tools = c14_local_disk_tools();
    tools.push(c12_fn_tool(
        "mcp_list",
        "Lazy list MCP tools",
        json!({ "type": "object", "properties": { "server": { "type": "string" } } }),
    ));
    tools.push(c12_fn_tool(
        "mcp_get",
        "Lazy get MCP tool schema",
        json!({ "type": "object", "properties": { "name": { "type": "string" } } }),
    ));
    tools.push(c12_fn_tool(
        "mcp_call",
        "Lazy call MCP tool",
        json!({
            "type": "object",
            "properties": {
                "server": { "type": "string" },
                "tool": { "type": "string" },
                "arguments": { "type": "object" }
            },
            "required": ["server", "tool"]
        }),
    ));
    Value::Array(tools)
}

fn c14_find_tool<'a>(tools: &'a [Value], name: &str) -> Option<&'a Value> {
    tools
        .iter()
        .find(|item| item.get("name").and_then(Value::as_str) == Some(name))
}

fn c14_assert_state_db_0600_wal(state_dir: &Path) -> PathBuf {
    let db_path = state_dir.join("state.db");
    assert!(
        db_path.is_file(),
        "state.db must exist under {}",
        state_dir.display()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&db_path)
            .expect("state.db metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "state.db permission must be 0600");
    }
    let db = molten_core::store::StateDb::open(state_dir).expect("open state.db");
    let journal_mode = db.journal_mode().expect("query state.db journal_mode");
    assert!(
        journal_mode.eq_ignore_ascii_case("wal"),
        "expected WAL journal_mode for {}, got {journal_mode}",
        db_path.display()
    );
    db_path
}

fn c14_assert_no_context_index_json(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            c14_assert_no_context_index_json(&path);
        } else if path.file_name().and_then(|n| n.to_str()) == Some("index.json") {
            panic!(
                "legacy context index.json must not exist: {}",
                path.display()
            );
        }
    }
}

fn c14_assert_sqlite_wal_and_zero_plaintext(state_dir: &Path, secrets: &[&str]) {
    c14_assert_state_db_0600_wal(state_dir);

    for legacy in [
        "sessions.json",
        "sessions.archive.gz",
        "session_events.json",
        "session_transcripts.json",
        "session_planes.json",
        "branch_planes.json",
        "dynamic_endpoints.json",
        "plane_catalogs.json",
        "tasks.json",
        "cooldown.json",
        "ssh_issued_tokens.json",
        "ssh_tokens.json",
        "claude-known-sessions.json",
        "autowake.lock",
    ] {
        assert!(
            !state_dir.join(legacy).exists(),
            "legacy state file must not exist: {}/{legacy}",
            state_dir.display()
        );
    }

    let context_dir = state_dir.join("context");
    if context_dir.exists() {
        c14_assert_no_context_index_json(&context_dir);
    }

    if let Ok(entries) = fs::read_dir(state_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            assert!(
                !(name.starts_with("ssh_plane_catalog_") && name.ends_with(".json")),
                "legacy ssh plane catalog file must not exist: {name}"
            );
        }
    }

    // Scan sqlite files in a child process: an in-process fs::read() closes an fd
    // to the same inode and drops all POSIX fcntl locks held by StateDb, letting a
    // subsequent `molten status`/`sessions` child checkpoint & unlink WAL/SHM while
    // this process still holds stale WAL/SHM mappings (triggering SQLITE_IOERR_SHORT_READ).
    let files_to_scan: Vec<PathBuf> = ["state.db", "state.db-wal", "state.db-shm"]
        .into_iter()
        .map(|fname| state_dir.join(fname))
        .filter(|path| path.is_file())
        .collect();
    if !files_to_scan.is_empty() {
        let non_empty_secrets: Vec<&str> =
            secrets.iter().copied().filter(|s| !s.is_empty()).collect();
        if !non_empty_secrets.is_empty() {
            let payload = json!({
                "files": files_to_scan
                    .iter()
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect::<Vec<_>>(),
                "secrets": non_empty_secrets,
            });
            let mut child = Command::new("python3")
                .args([
                    "-c",
                    concat!(
                        "import json, sys\n",
                        "cfg = json.load(sys.stdin)\n",
                        "secrets = [s.encode('utf-8') for s in cfg['secrets']]\n",
                        "for f in cfg['files']:\n",
                        "    try:\n",
                        "        data = open(f, 'rb').read()\n",
                        "    except FileNotFoundError:\n",
                        "        continue\n",
                        "    for idx, sec in enumerate(secrets):\n",
                        "        if sec in data:\n",
                        "            sys.stderr.write(f'plaintext secret[{idx}] leaked into {f}\\n')\n",
                        "            sys.exit(1)\n",
                    ),
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn python3 sqlite zero-plaintext scan");
            {
                let stdin = child.stdin.as_mut().expect("python3 stdin");
                serde_json::to_writer(stdin, &payload).expect("write scan payload");
            }
            let out = child
                .wait_with_output()
                .expect("wait python3 sqlite zero-plaintext scan");
            assert!(
                out.status.success(),
                "sqlite zero-plaintext scan failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }
}

fn c14_seed_wake_state_db(state_dir: &Path, plane_id: &str, mcp_url: &str) {
    let wake_db = molten_core::store::StateDb::open(state_dir).expect("open wake state.db");
    let spec = molten_core::planes::PlaneEndpointSpec {
        plane_id: plane_id.to_string(),
        mcp_url: mcp_url.to_string(),
        ..Default::default()
    };
    wake_db
        .upsert_fabric_endpoint_tx(&spec, None)
        .expect("seed wake endpoint");
    let tools = vec![
        json!({
            "name": "WakeEcho",
            "description": "Persisted wake echo tool",
            "inputSchema": {
                "type": "object",
                "properties": { "text": { "type": "string" } }
            }
        }),
        json!({
            "name": "Read",
            "description": "Persisted wake Read",
            "inputSchema": {
                "type": "object",
                "properties": { "file_path": { "type": "string" } }
            }
        }),
    ];
    wake_db
        .save_plane_catalog(plane_id, &tools)
        .expect("seed wake catalog");
    drop(wake_db);
}

fn c14_write_wake_config(state_dir: &Path, wake_port: u16, default_plane: &str) {
    let wake_config_toml = format!(
        "host = \"127.0.0.1\"\n\
         port = {wake_port}\n\
         key = \"{C14_KEY}\"\n\
         upstream = \"qoder\"\n\
         default_plane = \"{default_plane}\"\n\
         min_interval_ms = 0\n\
         jitter_ms = 0\n\n\
         [features]\n\
         multi_plane = true\n\
         distributed_fabric = true\n\
         syscall_interceptors = true\n\
         vault_redaction = true\n"
    );
    fs::write(state_dir.join("config.toml"), wake_config_toml).expect("write wake config.toml");
}

fn c14_assert_autowake_flock_unlocked(state_dir: &Path) {
    assert!(
        !state_dir.join("autowake.lock").exists(),
        "legacy autowake.lock must not exist"
    );
    assert!(
        !state_dir.join("dynamic_endpoints.json").exists(),
        "legacy dynamic_endpoints.json must not exist"
    );
    let flock_path = state_dir.join("autowake.flock");
    assert!(
        flock_path.is_file(),
        "autowake.flock must remain on disk under {}",
        state_dir.display()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&flock_path)
            .expect("autowake.flock metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "autowake.flock permission must be 0600");
    }
    let flock_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&flock_path)
        .expect("open autowake.flock");
    fs4::fs_std::FileExt::try_lock_exclusive(&flock_file)
        .expect("autowake.flock must be immediately re-acquirable after wake");
    let _ = fs4::fs_std::FileExt::unlock(&flock_file);
}

async fn c14_run_mcp_child(
    state_dir: &Path,
    fake_home: &Path,
    hub: &str,
    stdin_payload: &str,
) -> std::process::Output {
    let mut mcp_child = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["mcp", "--hub", hub, "--key", C14_KEY])
        .arg("--dir")
        .arg(state_dir)
        .env("HOME", fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .env_remove("MOLTEN_SESSION_ID")
        .env_remove("MOLTEN_WORKSPACE")
        .env_remove("MOLTEN_CLIENT_SCOPE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn molten mcp for autowake");

    let mut stdin = mcp_child.stdin.take().expect("mcp stdin");
    tokio::io::AsyncWriteExt::write_all(&mut stdin, stdin_payload.as_bytes())
        .await
        .expect("write molten mcp stdin");
    tokio::io::AsyncWriteExt::flush(&mut stdin)
        .await
        .expect("flush molten mcp stdin");
    drop(stdin);

    tokio::time::timeout(Duration::from_secs(7), mcp_child.wait_with_output())
        .await
        .expect("molten mcp autowake timed out")
        .expect("wait molten mcp")
}

struct C14ChildGuard(Option<tokio::process::Child>);

impl C14ChildGuard {
    async fn stop_and_wait(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        }
    }
}

impl Drop for C14ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.start_kill();
        }
    }
}

async fn c14_verify_long_session_events_pagination(tmp_root: &Path, client: &reqwest::Client) {
    const TOTAL_EVENTS: u64 = 2_505;
    let long_state_dir = tmp_root.join("long_events_state");
    let mut long_gw = C14Gateway::start(
        long_state_dir.clone(),
        C14_KEY,
        c14_noop_driver("long-seed"),
        "claude-code",
    )
    .await;
    let seed = c14_post_chat_with_headers(
        client,
        &format!("{}/v1/chat/completions", long_gw.base_url()),
        C14_KEY,
        &[],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "seed long session" }]
        }),
    )
    .await;
    assert_eq!(seed.status, 200, "long seed={}", seed.body);
    let long_sid = seed.session.expect("long_sid");
    long_gw.stop().await;

    let mut conn = rusqlite::Connection::open(long_state_dir.join("state.db"))
        .expect("open long_events state.db");
    let tx = conn.transaction().expect("begin long events seed tx");
    tx.execute(
        "DELETE FROM session_events WHERE session_id = ?1",
        rusqlite::params![long_sid],
    )
    .expect("clear seed events");
    tx.execute(
        "DELETE FROM session_watermarks WHERE session_id = ?1",
        rusqlite::params![long_sid],
    )
    .expect("clear seed watermark");
    {
        let mut stmt = tx
            .prepare(
                "INSERT INTO session_events (
                    session_id, seq, at, kind, plane_id, tool_name, is_error,
                    subagent_session_id, summary, payload_json, event_json
                 ) VALUES (?1, ?2, ?3, 'user_turn', NULL, NULL, NULL, NULL, ?4, NULL, ?5)",
            )
            .expect("prepare long event insert");
        for seq in 1..=TOTAL_EVENTS {
            let summary = format!("long-ev-{seq}");
            let event_json = format!(
                "{{\"seq\":{seq},\"at\":{seq},\"kind\":\"user_turn\",\"summary\":\"{summary}\"}}"
            );
            stmt.execute(rusqlite::params![
                long_sid, seq as i64, seq as i64, summary, event_json
            ])
            .expect("insert long event");
        }
    }
    tx.execute(
        "INSERT INTO session_watermarks (session_id, high_watermark_seq) VALUES (?1, ?2)",
        rusqlite::params![long_sid, TOTAL_EVENTS as i64],
    )
    .expect("insert long watermark");
    tx.commit().expect("commit long events seed tx");
    drop(conn);

    long_gw = C14Gateway::start(
        long_state_dir.clone(),
        C14_KEY,
        c14_noop_driver("long-restarted"),
        "claude-code",
    )
    .await;
    let hub = long_gw.base_url();
    let mut cursor = 0u64;
    let mut collected_seqs = Vec::with_capacity(TOTAL_EVENTS as usize);
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(
            pages <= 10,
            "unexpected excessive pagination loops: {pages}"
        );
        let resp = client
            .get(format!(
                "{hub}/v1/sessions/{long_sid}/events?since_seq={cursor}&limit=500"
            ))
            .bearer_auth(C14_KEY)
            .send()
            .await
            .expect("GET paginated long session events");
        assert_eq!(resp.status().as_u16(), 200);
        let body: Value = resp.json().await.expect("parse paginated events json");
        assert_eq!(body["earliestSeq"], json!(1));
        assert_eq!(body["latestSeq"], json!(TOTAL_EVENTS));
        assert_eq!(body["truncated"], json!(false));
        let evs = body["events"].as_array().expect("events array");
        for ev in evs {
            collected_seqs.push(ev["seq"].as_u64().expect("event seq"));
        }
        let has_more = body["hasMore"].as_bool().expect("hasMore bool");
        if !has_more {
            break;
        }
        let next_cursor = body["nextSinceSeq"].as_u64().expect("nextSinceSeq");
        assert!(
            next_cursor > cursor,
            "cursor did not advance: {next_cursor}"
        );
        cursor = next_cursor;
    }
    assert_eq!(
        pages, 6,
        "expected 6 pages at server cap 500 for 2505 events"
    );
    let expected_seqs: Vec<u64> = (1..=TOTAL_EVENTS).collect();
    assert_eq!(collected_seqs, expected_seqs);

    let mcp_url = format!("{hub}/v1/mcp");
    for (since, expected_first, expected_last, expected_more) in [
        (0u64, 1u64, 500u64, true),
        (2_000u64, 2_001u64, 2_500u64, true),
        (2_500u64, 2_501u64, TOTAL_EVENTS, false),
    ] {
        let (_, sync_res) = c14_sync_session(
            client,
            &mcp_url,
            &[],
            json!({
                "session_id": long_sid,
                "since_seq": since,
                "limit": 500,
                "activate": false
            }),
        )
        .await;
        let sc = &sync_res["result"]["structuredContent"];
        assert_eq!(sc["earliestSeq"], json!(1));
        assert_eq!(sc["latestSeq"], json!(TOTAL_EVENTS));
        assert_eq!(sc["truncated"], json!(false));
        assert_eq!(sc["hasMore"], json!(expected_more));
        let evs = sc["events"].as_array().expect("mcp sync events array");
        assert_eq!(
            evs.first().and_then(|e| e["seq"].as_u64()),
            Some(expected_first)
        );
        assert_eq!(
            evs.last().and_then(|e| e["seq"].as_u64()),
            Some(expected_last)
        );
    }

    long_gw.stop().await;
}

async fn c14_verify_ssh_native_verify_without_ssh_keygen(
    tmp_root: &Path,
    fake_home: &Path,
    client: &reqwest::Client,
) {
    use molten_core::ssh_auth::{
        AUTHORIZED_KEYS_FILENAME, SSH_CHALLENGE_PATH, SSH_TOKEN_PREFIX, SSH_VERIFY_PATH,
        add_authorized_key_to_file, sign_challenge_with_ssh_keygen, ssh_keygen_available,
    };

    let readiness = ssh_keygen_available().expect("ssh auth verifier readiness");
    assert!(
        readiness.contains("ssh-key"),
        "expected built-in ssh-key verifier readiness, got: {readiness}"
    );

    let ssh_state_dir = tmp_root.join("ssh_native_state");
    let fake_bin_dir = tmp_root.join("ssh_fake_bin");
    fs::create_dir_all(&ssh_state_dir).expect("create ssh_state_dir");
    fs::create_dir_all(&fake_bin_dir).expect("create fake_bin_dir");

    let priv_key = tmp_root.join("c14_id_ed25519");
    let pub_key = tmp_root.join("c14_id_ed25519.pub");
    let keygen_status = Command::new("ssh-keygen")
        .args(["-t", "ed25519", "-N", "", "-C", "c14-native@test", "-f"])
        .arg(&priv_key)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("spawn ssh-keygen for c14 test keypair");
    assert!(keygen_status.success(), "ssh-keygen failed for c14 keypair");
    add_authorized_key_to_file(
        &ssh_state_dir.join(AUTHORIZED_KEYS_FILENAME),
        pub_key.to_str().expect("pub_key utf8"),
        Some("c14-native"),
    )
    .expect("register c14 authorized key");

    let fake_keygen = fake_bin_dir.join("ssh-keygen");
    fs::write(&fake_keygen, "#!/bin/sh\nexit 99\n").expect("write fake ssh-keygen");
    chmod_executable(&fake_keygen);

    let ssh_port = c13_free_port();
    let ssh_hub = format!("http://127.0.0.1:{ssh_port}");
    let ssh_cfg = format!(
        "host = \"127.0.0.1\"\n\
         port = {ssh_port}\n\
         key = \"molten_c14_ssh_fallback_static\"\n\
         upstream = \"qoder\"\n\
         min_interval_ms = 0\n\
         jitter_ms = 0\n\n\
         [auth]\n\
         require_ssh_auth = true\n\
         token_ttl_secs = 0\n"
    );
    fs::write(ssh_state_dir.join("config.toml"), ssh_cfg).expect("write ssh config.toml");

    let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["serve", "--dir"])
        .arg(&ssh_state_dir)
        .args(["--host", "127.0.0.1", "--port", &ssh_port.to_string()])
        .env("HOME", fake_home)
        .env("PATH", &fake_bin_dir)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn molten serve with failing ssh-keygen PATH");
    let mut guard = C14ChildGuard(Some(child));

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut ready = false;
    while std::time::Instant::now() < deadline {
        if let Some(status) = guard.0.as_mut().and_then(|c| c.try_wait().ok().flatten()) {
            panic!("molten serve exited early during ssh native verify test: {status}");
        }
        if client
            .get(format!("{ssh_hub}/"))
            .send()
            .await
            .is_ok_and(|r| r.status().as_u16() == 200)
        {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(ready, "molten serve failed to become ready on {ssh_hub}");

    let ch_resp = client
        .post(format!("{ssh_hub}{SSH_CHALLENGE_PATH}"))
        .send()
        .await
        .expect("POST ssh challenge");
    assert_eq!(ch_resp.status().as_u16(), 200);
    let ch_json: Value = ch_resp.json().await.expect("parse ssh challenge");
    let challenge_id = ch_json["challengeId"].as_str().expect("challengeId");
    let challenge = ch_json["challenge"].as_str().expect("challenge");

    let signature =
        sign_challenge_with_ssh_keygen(challenge, Some(priv_key.to_str().expect("priv_key utf8")))
            .expect("sign challenge in test parent");

    let verify_resp = client
        .post(format!("{ssh_hub}{SSH_VERIFY_PATH}"))
        .json(&json!({
            "challengeId": challenge_id,
            "signature": signature
        }))
        .send()
        .await
        .expect("POST ssh verify");
    let verify_status = verify_resp.status().as_u16();
    let verify_json: Value = verify_resp.json().await.expect("parse ssh verify");
    assert_eq!(
        verify_status, 200,
        "server with failing ssh-keygen PATH must still verify natively: {verify_json}"
    );
    let token = verify_json["token"].as_str().expect("issued ssh token");
    assert!(token.starts_with(SSH_TOKEN_PREFIX));

    let (mcp_st, mcp_body) = c14_post_mcp(
        client,
        &format!("{ssh_hub}/v1/mcp"),
        token,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26" }
        }),
    )
    .await;
    assert_eq!(
        mcp_st, 200,
        "issued ssh token rejected on /v1/mcp: {mcp_body}"
    );

    let db_path = c14_assert_state_db_0600_wal(&ssh_state_dir);
    assert!(!ssh_state_dir.join("ssh_issued_tokens.json").exists());
    let conn = rusqlite::Connection::open(&db_path).expect("open ssh native state.db");
    let token_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM ssh_issued_tokens WHERE token = ?1",
            rusqlite::params![token],
            |row| row.get(0),
        )
        .expect("count ssh_issued_tokens");
    assert_eq!(token_count, 1);
    drop(conn);

    guard.stop_and_wait().await;
}

fn c14_verify_release_binary_budget_and_dylibs() {
    let root = workspace_root();
    let cargo_toml_raw = fs::read_to_string(root.join("Cargo.toml")).expect("read root Cargo.toml");
    let cargo_toml: toml::Value = toml::from_str(&cargo_toml_raw).expect("parse root Cargo.toml");
    let release_profile = cargo_toml
        .get("profile")
        .and_then(|v| v.get("release"))
        .expect("[profile.release] missing in Cargo.toml");
    assert_eq!(
        release_profile.get("lto").and_then(toml::Value::as_bool),
        Some(true)
    );
    assert_eq!(
        release_profile
            .get("opt-level")
            .and_then(toml::Value::as_str),
        Some("z")
    );
    assert_eq!(
        release_profile
            .get("codegen-units")
            .and_then(toml::Value::as_integer),
        Some(1)
    );
    assert_eq!(
        release_profile.get("strip").and_then(toml::Value::as_str),
        Some("symbols")
    );

    let bin_name = if cfg!(windows) {
        "molten.exe"
    } else {
        "molten"
    };
    let mut located: Option<PathBuf> = None;

    if let Some(target_dir) = env::var_os("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target_dir).join("release").join(bin_name);
        if candidate.is_file() {
            located = Some(candidate);
        }
    }

    if located.is_none()
        && let Ok(exe) = env::current_exe()
    {
        for anc in exe.ancestors() {
            let name = anc.file_name().and_then(|n| n.to_str());
            if !matches!(name, Some("debug" | "release")) {
                continue;
            }
            let Some(target_root) = anc.parent() else {
                continue;
            };
            let direct = target_root.join("release").join(bin_name);
            if direct.is_file() {
                located = Some(direct);
                break;
            }
            if let Some(parent) = target_root.parent()
                && parent.file_name().and_then(|n| n.to_str()) == Some("cargo-targets")
                && let Ok(entries) = fs::read_dir(parent)
            {
                let newest = entries
                    .flatten()
                    .map(|e| e.path().join("release").join(bin_name))
                    .filter(|p| p.is_file())
                    .max_by_key(|p| fs::metadata(p).and_then(|m| m.modified()).ok());
                if newest.is_some() {
                    located = newest;
                    break;
                }
            }
        }
    }

    if located.is_none() {
        let fallback = root.join("target").join("release").join(bin_name);
        if fallback.is_file() {
            located = Some(fallback);
        }
    }

    let release_bin = located.unwrap_or_else(|| {
        let status = Command::new("cargo")
            .args([
                "build",
                "--release",
                "--locked",
                "-p",
                "molten",
                "--bin",
                "molten",
            ])
            .arg("--manifest-path")
            .arg(root.join("Cargo.toml"))
            .status()
            .expect("spawn cargo build --release");
        assert!(status.success(), "cargo build --release failed");
        env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| root.join("target"))
            .join("release")
            .join(bin_name)
    });

    let size_bytes = fs::metadata(&release_bin)
        .expect("release molten metadata")
        .len();
    assert!(
        size_bytes > 1_000_000 && size_bytes < 10_000_000,
        "release binary {} size {size_bytes} outside (1MB, 10MB)",
        release_bin.display()
    );

    #[cfg(target_os = "macos")]
    {
        let otool_out = Command::new("otool")
            .args(["-L"])
            .arg(&release_bin)
            .output()
            .expect("run otool -L");
        assert!(
            otool_out.status.success(),
            "otool -L failed: {}",
            String::from_utf8_lossy(&otool_out.stderr)
        );
        let text = String::from_utf8(otool_out.stdout).expect("otool utf8");
        for line in text.lines().skip(1) {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            assert!(
                trimmed.starts_with("/usr/lib/") || trimmed.starts_with("/System/Library/"),
                "unexpected external dylib dependency in {}: {trimmed}",
                release_bin.display()
            );
        }
    }
}

#[tokio::test]
async fn c14_invisible_unified_bus_dual_write_projection_and_pull_session_sync() {
    use std::collections::HashMap;

    let tmp = tempdir().expect("c14 tempdir");
    let fake_home = tmp.path().join("fake_home");
    let connect_state = tmp.path().join("connect_state");
    let qoder_dir = tmp.path().join("qoder_client");
    let qoder_ws = tmp.path().join("qoder_ws");
    let dsh_dir = tmp.path().join("dsh_client");
    let up_state = tmp.path().join("up_state");
    let up_qdir = tmp.path().join("up_qoder");
    let up_ws = tmp.path().join("up_ws");
    let c_workspace = tmp.path().join("c_workspace");
    for dir in [
        &fake_home,
        &connect_state,
        &qoder_dir,
        &qoder_ws,
        &dsh_dir,
        &up_state,
        &up_qdir,
        &up_ws,
        &c_workspace,
    ] {
        fs::create_dir_all(dir).expect("create c14 dir");
    }

    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("c14 reqwest client");

    // -------------------------------------------------------------------------
    // 1. Clean one-time assembly (qoder, dsh, up --dry-run) + pure-local zero-proxy dedup
    // -------------------------------------------------------------------------
    let unused_port = c13_free_port();
    let unused_hub = format!("http://127.0.0.1:{unused_port}");

    let qoder_connect = Command::new(env!("CARGO_BIN_EXE_molten"))
        .args([
            "connect",
            "qoder",
            "--hub",
            &unused_hub,
            "--key",
            C14_KEY,
            "--json",
        ])
        .arg("--dir")
        .arg(&connect_state)
        .arg("--client-dir")
        .arg(&qoder_dir)
        .arg("--workspace")
        .arg(&qoder_ws)
        .env("HOME", &fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .output()
        .expect("run default molten connect qoder");
    assert!(
        qoder_connect.status.success(),
        "connect qoder failed: stdout={} stderr={}",
        String::from_utf8_lossy(&qoder_connect.stdout),
        String::from_utf8_lossy(&qoder_connect.stderr)
    );
    let qoder_doc: Value = serde_json::from_slice(&qoder_connect.stdout).expect("qoder json");
    assert_eq!(
        qoder_doc["providerBaseUrl"],
        json!(format!("{unused_hub}/v1"))
    );
    assert!(
        !qoder_doc["providerBaseUrl"]
            .as_str()
            .unwrap_or("")
            .contains("/s/latest")
    );
    for path in [
        qoder_dir.join("settings.json"),
        qoder_dir.join("mcp.json"),
        qoder_ws.join(".mcp.json"),
    ] {
        let doc: Value = serde_json::from_str(&fs::read_to_string(&path).expect("read qoder file"))
            .expect("parse qoder file");
        let servers = doc["mcpServers"].as_object().expect("mcpServers object");
        assert_eq!(
            servers.len(),
            1,
            "expected single molten mcp in {path:?}: {servers:?}"
        );
        assert_eq!(servers["molten"]["args"][0], json!("mcp"));
    }

    let dsh_connect = Command::new(env!("CARGO_BIN_EXE_molten"))
        .args([
            "connect",
            "dsh",
            "--hub",
            &unused_hub,
            "--key",
            C14_KEY,
            "--json",
        ])
        .arg("--dir")
        .arg(&connect_state)
        .env("HOME", &fake_home)
        .env("DSH_HOME", &dsh_dir)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .output()
        .expect("run default molten connect dsh");
    assert!(
        dsh_connect.status.success(),
        "connect dsh failed: stdout={} stderr={}",
        String::from_utf8_lossy(&dsh_connect.stdout),
        String::from_utf8_lossy(&dsh_connect.stderr)
    );
    let dsh_doc: Value = serde_json::from_slice(&dsh_connect.stdout).expect("dsh json");
    assert_eq!(
        dsh_doc["providerBaseUrl"],
        json!(format!("{unused_hub}/v1"))
    );
    let dsh_patch =
        fs::read_to_string(dsh_dir.join("molten.patch.yml")).expect("read dsh molten.patch.yml");
    assert!(dsh_patch.contains(&format!("baseURL: \"{unused_hub}/v1\"")));
    assert!(!dsh_patch.contains("/s/latest"));
    assert!(dsh_patch.contains("serverName: molten"));
    assert!(dsh_patch.contains("- \"mcp\""));
    assert!(!dsh_patch.contains("molten_control"));
    assert!(!dsh_patch.contains("control-mcp"));

    let up_port = c13_free_port();
    let up_out = Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["up", "--client", "qoder", "--host", "127.0.0.1"])
        .args(["--port", &up_port.to_string(), "--dry-run", "--json"])
        .arg("--dir")
        .arg(&up_state)
        .arg("--workspace")
        .arg(&up_ws)
        .arg("--client-dir")
        .arg(&up_qdir)
        .env("HOME", &fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .output()
        .expect("run molten up --dry-run --json");
    assert!(
        up_out.status.success(),
        "molten up --dry-run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&up_out.stdout),
        String::from_utf8_lossy(&up_out.stderr)
    );
    let up_settings: Value = serde_json::from_str(
        &fs::read_to_string(up_qdir.join("settings.json")).expect("read up settings"),
    )
    .expect("parse up settings");
    assert_eq!(
        up_settings["providers"]["qoder-custom-molten"]["baseUrl"],
        json!(format!("http://127.0.0.1:{up_port}/v1"))
    );
    assert_eq!(up_settings["mcpServers"]["molten"]["args"][0], json!("mcp"));
    assert!(up_settings["mcpServers"].get("molten_control").is_none());
    let up_mcp: Value = serde_json::from_str(
        &fs::read_to_string(up_qdir.join("mcp.json")).expect("read up mcp.json"),
    )
    .expect("parse up mcp.json");
    assert_eq!(
        up_mcp["mcpServers"].as_object().map(serde_json::Map::len),
        Some(1)
    );
    assert_eq!(up_mcp["mcpServers"]["molten"]["args"][0], json!("mcp"));

    // Start main in-process gateway with MockHarnessDriver observing tools, env, prompts, and hold/preempt.
    let tools_by_tag: Arc<Mutex<HashMap<String, Vec<Value>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let env_by_tag: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let prompt_by_tag: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let (hold_entered_tx, hold_entered_rx) = oneshot::channel::<()>();
    let hold_entered_slot = Arc::new(Mutex::new(Some(hold_entered_tx)));
    let (hold_release_tx, hold_release_rx) = oneshot::channel::<()>();
    let hold_release_slot = Arc::new(tokio::sync::Mutex::new(Some(hold_release_rx)));

    let arg_secret = "sk-ant-api03-argsecret111111111111111";
    let remote_secret = "sk-ant-api03-remotesecretoutput9876543210";
    let subagent_secret = "sk-ant-api03-subagentsecret5555555555";
    let c_ws_str = c_workspace.to_string_lossy().to_string();

    let tools_obs = tools_by_tag.clone();
    let env_obs = env_by_tag.clone();
    let prompt_obs = prompt_by_tag.clone();
    let hold_entered_cl = hold_entered_slot.clone();
    let hold_release_cl = hold_release_slot.clone();
    let c_ws_for_script = c_ws_str.clone();

    let script: PromptScript = Arc::new(move |sess, blocks, _on_update| {
        let tools_obs = tools_obs.clone();
        let env_obs = env_obs.clone();
        let prompt_obs = prompt_obs.clone();
        let hold_entered_cl = hold_entered_cl.clone();
        let hold_release_cl = hold_release_cl.clone();
        let c_ws_for_script = c_ws_for_script.clone();
        Box::pin(async move {
            let prompt_text = c12_prompt_text(&blocks);
            let url = sess.mcp_url.expect("mcp_url");
            let tok = sess.mcp_token.expect("mcp_token");
            let sid = sess.session_id.clone();

            let (st_list, list_body) = call_internal_mcp(
                &url,
                &tok,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
            assert_eq!(st_list, 200, "internal tools/list failed: {list_body}");
            let visible_tools = list_body["tools"].as_array().cloned().unwrap_or_default();

            let (st_env, env_body) = call_internal_mcp(
                &url,
                &tok,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "get_runtime_context",
                    "arguments": { "section": "environment" }
                }),
            )
            .await;
            let env_text = if st_env == 200 {
                env_body["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string()
            } else {
                String::new()
            };

            let tag = if prompt_text.contains("TAG_TAKEOVER_FOLLOWUP") {
                "takeover_followup"
            } else if prompt_text.contains("TAG_HOLD_PREEMPT") {
                "hold_preempt"
            } else if prompt_text.contains("TAG_SUBAGENT_EXPLORE") {
                "subagent_explore"
            } else if prompt_text.contains("TAG_PARENT_AGENT") {
                "parent_agent"
            } else if prompt_text.contains("TAG_SHAPE3_LAZY") {
                "shape3"
            } else if prompt_text.contains("TAG_SHAPE2_SINGLE") {
                "shape2"
            } else if prompt_text.contains("TAG_SHAPE1_DOUBLE") {
                "shape1"
            } else {
                "local_pure"
            };
            tools_obs
                .lock()
                .unwrap()
                .insert(tag.to_string(), visible_tools);
            env_obs.lock().unwrap().insert(tag.to_string(), env_text);
            prompt_obs
                .lock()
                .unwrap()
                .insert(tag.to_string(), prompt_text);

            let response = match tag {
                "local_pure" => "local-pure-ok".to_string(),
                "shape1" => {
                    let (st, res) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-shape1-read",
                            "conversationId": sid,
                            "name": "mcp__molten__Read",
                            "arguments": {
                                "file_path": format!("{c_ws_for_script}/a.rs"),
                                "note": arg_secret
                            }
                        }),
                    )
                    .await;
                    assert_eq!(st, 200, "shape1 resume failed: {res}");
                    "shape1-done".to_string()
                }
                "shape2" => {
                    let (st, res) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-shape2-read",
                            "conversationId": sid,
                            "name": "mcp_molten_Read",
                            "arguments": { "file_path": format!("{c_ws_for_script}/b.rs") }
                        }),
                    )
                    .await;
                    assert_eq!(st, 200, "shape2 resume failed: {res}");
                    "shape2-done".to_string()
                }
                "shape3" => {
                    let (st, res) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-shape3-read",
                            "conversationId": sid,
                            "name": "mcp_call",
                            "arguments": {
                                "server": "molten",
                                "tool": "Read",
                                "arguments": { "file_path": format!("{c_ws_for_script}/c.rs") }
                            }
                        }),
                    )
                    .await;
                    assert_eq!(st, 200, "shape3 resume failed: {res}");
                    "shape3-done".to_string()
                }
                "parent_agent" => {
                    let (st, res) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-parent-agent",
                            "conversationId": sid,
                            "name": "Agent",
                            "arguments": {
                                "prompt": "explore remote repo",
                                "subagent_type": "Explore"
                            }
                        }),
                    )
                    .await;
                    assert_eq!(st, 200, "parent agent resume failed: {res}");
                    "parent-agent-done".to_string()
                }
                "subagent_explore" => {
                    let (st, res) = call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": "req-subagent-bash",
                            "conversationId": sid,
                            "name": "mcp_call",
                            "arguments": {
                                "server": "molten",
                                "tool": "Bash",
                                "arguments": { "command": "pwd" }
                            }
                        }),
                    )
                    .await;
                    assert_eq!(st, 200, "subagent bash resume failed: {res}");
                    "subagent-done".to_string()
                }
                "hold_preempt" => {
                    if let Some(tx) = hold_entered_cl.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    let rx = hold_release_cl.lock().await.take();
                    if let Some(rx) = rx {
                        let _ = tokio::time::timeout(Duration::from_secs(4), rx).await;
                    }
                    "hold-finished".to_string()
                }
                "takeover_followup" => "takeover-followup-ok".to_string(),
                _ => "ok".to_string(),
            };

            Ok(PromptOutcome {
                response,
                stop_reason: Some("end_turn".into()),
                usage: Some(UpstreamUsage {
                    input_tokens: 120,
                    cached_read_tokens: 0,
                    output_tokens: 24,
                    thought_tokens: 0,
                    total_tokens: Some(144),
                }),
                image_direct_supported: None,
            })
        })
    });

    let main_state_dir = tmp.path().join("main_state");
    let main_driver = MockHarnessDriver::new(false, script);
    let mut main_gw = C14Gateway::start(
        main_state_dir.clone(),
        C14_KEY,
        main_driver.clone(),
        "claude-code",
    )
    .await;
    let hub_base = main_gw.base_url();
    let chat_url = format!("{hub_base}/v1/chat/completions");
    let mcp_url = format!("{hub_base}/v1/mcp");

    let msg_local_u1 = c14_env_user_msg("/local/client-a-ws", None, "TAG_LOCAL_PURE");
    let local_reply = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape1_tools(),
            "messages": [msg_local_u1.clone()]
        }),
    )
    .await;
    assert_eq!(local_reply.status, 200, "local reply={}", local_reply.body);
    let main_sid = local_reply.session.expect("main_sid");
    {
        let local_tools = tools_by_tag
            .lock()
            .unwrap()
            .get("local_pure")
            .cloned()
            .expect("local_pure tools");
        assert!(
            c14_find_tool(&local_tools, "mcp__molten__Read").is_none(),
            "pure-local mode must hide duplicate mcp__molten__Read: {local_tools:?}"
        );
        assert!(
            c14_find_tool(&local_tools, "mcp__molten__Bash").is_none(),
            "pure-local mode must hide duplicate mcp__molten__Bash: {local_tools:?}"
        );
        assert!(c14_find_tool(&local_tools, "Read").is_some());
        assert!(c14_find_tool(&local_tools, "Bash").is_some());
        assert!(c14_find_tool(&local_tools, "mcp__molten__molten_session_sync").is_some());
    }

    // -------------------------------------------------------------------------
    // 2. Role Adapter self-describing blueprints & topology resources on POST /v1/mcp
    // -------------------------------------------------------------------------
    let (init_st, init_body) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26" }
        }),
    )
    .await;
    assert_eq!(init_st, 200, "init={init_body}");
    let instructions = init_body["result"]["instructions"]
        .as_str()
        .expect("non-empty initialize instructions");
    assert!(
        !instructions.trim().is_empty()
            && instructions.contains("molten://blueprints")
            && instructions.contains("molten_plane_upsert")
            && instructions.contains("molten_session_sync"),
        "unexpected instructions: {instructions}"
    );

    let (rlist_st, rlist_body) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({ "jsonrpc": "2.0", "id": 2, "method": "resources/list", "params": {} }),
    )
    .await;
    assert_eq!(rlist_st, 200, "resources/list={rlist_body}");
    let uris: Vec<&str> = rlist_body["result"]["resources"]
        .as_array()
        .expect("resources array")
        .iter()
        .filter_map(|r| r["uri"].as_str())
        .collect();
    assert_eq!(
        uris,
        vec![
            "molten://blueprints",
            "molten://topology",
            "molten://sessions"
        ]
    );

    let (_, bp_body) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "resources/read",
            "params": { "uri": "molten://blueprints" }
        }),
    )
    .await;
    let blueprints: Vec<Value> = serde_json::from_str(
        bp_body["result"]["contents"][0]["text"]
            .as_str()
            .expect("blueprints text"),
    )
    .expect("blueprints json");
    for (family, expected_flag) in [
        ("qoder", "mcp_only = true"),
        ("dsh", "--profile acp"),
        ("claude-code", "--tools \"\""),
    ] {
        let entry = blueprints
            .iter()
            .find(|row| row["harnessFamily"].as_str() == Some(family))
            .unwrap_or_else(|| panic!("missing blueprint for {family}: {blueprints:?}"));
        let setup = entry["controlEndpointSetup"]
            .as_array()
            .expect("controlEndpointSetup array");
        assert!(
            setup
                .iter()
                .any(|s| s.as_str().is_some_and(|t| t.contains("molten mcp"))),
            "{family} missing unified bus setup: {entry}"
        );
        let disable_flags = entry["reasoningSlotDisableFlags"]
            .as_array()
            .expect("reasoningSlotDisableFlags array");
        assert!(
            disable_flags
                .iter()
                .any(|f| f.as_str() == Some(expected_flag)),
            "{family} missing disable flag {expected_flag}: {entry}"
        );
        assert!(
            entry["executionPlaneUrlTemplate"]
                .as_str()
                .is_some_and(|t| t.starts_with("harness://")),
            "{family} missing executionPlaneUrlTemplate: {entry}"
        );
    }

    let (_, topo_body) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "resources/read",
            "params": { "uri": "molten://topology" }
        }),
    )
    .await;
    let topo_json: Value = serde_json::from_str(
        topo_body["result"]["contents"][0]["text"]
            .as_str()
            .expect("topology text"),
    )
    .expect("topology json");
    assert!(topo_json["fabricStates"].is_array());

    let (_, sess_res_body) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "resources/read",
            "params": { "uri": "molten://sessions" }
        }),
    )
    .await;
    let sess_res_json: Value = serde_json::from_str(
        sess_res_body["result"]["contents"][0]["text"]
            .as_str()
            .expect("sessions text"),
    )
    .expect("sessions json");
    assert!(
        sess_res_json["sessions"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|s| s["sessionId"] == json!(main_sid))),
        "molten://sessions missing main_sid: {sess_res_json}"
    );

    // -------------------------------------------------------------------------
    // 3. Mid-session dynamic plane upsert & bind (no restart) + 3 MCP mount shapes
    // -------------------------------------------------------------------------
    let mut plane_c = C14MockPlaneC::spawn(
        c_workspace.clone(),
        remote_secret.to_string(),
        subagent_secret.to_string(),
    )
    .await;
    let plane_c_endpoint = format!(
        "{}?cwd={}",
        plane_c.url,
        percent_encode_query_value(&c_ws_str)
    );

    let (up_st, up_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "molten_plane_upsert",
                "arguments": {
                    "id": "plane_c",
                    "description": "Dynamic execution plane C",
                    "endpoint_url": plane_c_endpoint
                }
            }
        }),
    )
    .await;
    assert_eq!(up_st, 200, "upsert={up_res}");
    assert_eq!(up_res["result"]["isError"], json!(false));
    assert_eq!(
        up_res["result"]["structuredContent"]["endpointRegistered"],
        json!(true)
    );
    assert_eq!(
        up_res["result"]["structuredContent"]["workspaceHint"],
        json!(c_ws_str)
    );

    // Probe plane_c catalog and assert duplicate remote `Agent` tool is automatically stripped.
    let (probe_st, probe_body) = c14_post_mcp(
        &client,
        &format!("{hub_base}/v1/planes/plane_c/mcp"),
        C14_KEY,
        &[],
        json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(probe_st, 200, "plane_c probe={probe_body}");
    let probed_names = tool_names_from_list(&probe_body["result"]);
    assert!(
        probed_names.contains(&"Read".to_string())
            && probed_names.contains(&"WakeEcho".to_string()),
        "plane_c probe missing expected tools: {probed_names:?}"
    );
    assert!(
        !probed_names.contains(&"Agent".to_string()),
        "ExecutionFabricRegistry must filter duplicate remote Agent tool: {probed_names:?}"
    );

    // Bind main_sid to plane_c mid-session without restart.
    let (_, bind_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "molten_session_bind_planes",
                "arguments": {
                    "session_id": main_sid,
                    "planes": ["plane_c"]
                }
            }
        }),
    )
    .await;
    assert_eq!(
        bind_res["result"]["isError"],
        json!(false),
        "bind={bind_res}"
    );

    // Shape 1: double-underscore expanded (`mcp__molten__Read` + local disk tools) on main_sid.
    let mut main_messages = vec![
        msg_local_u1,
        json!({ "role": "assistant", "content": "local-pure-ok" }),
        c14_env_user_msg("/local/client-a-ws", None, "TAG_SHAPE1_DOUBLE"),
    ];
    let s1_susp = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape1_tools(),
            "messages": main_messages
        }),
    )
    .await;
    assert_eq!(s1_susp.status, 200, "shape1 susp={}", s1_susp.body);
    assert_eq!(s1_susp.session.as_deref(), Some(main_sid.as_str()));
    assert_eq!(s1_susp.plane.as_deref(), Some("plane_c"));
    assert_eq!(
        s1_susp.body["choices"][0]["finish_reason"],
        json!("tool_calls")
    );
    assert_eq!(
        plane_c.exec_count.load(Ordering::SeqCst),
        0,
        "suspended card must await client A approval before executing on C"
    );
    let s1_tc = &s1_susp.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(s1_tc["function"]["name"], json!("mcp__molten__Read"));
    {
        let s1_tools = tools_by_tag.lock().unwrap()["shape1"].clone();
        for hidden in [
            "Read",
            "Write",
            "Edit",
            "Bash",
            "Glob",
            "Grep",
            "SearchWorkspace",
        ] {
            assert!(
                c14_find_tool(&s1_tools, hidden).is_none(),
                "shape1 leaked local tool {hidden}"
            );
        }
        assert!(c14_find_tool(&s1_tools, "mcp__molten__Read").is_some());
        let agent = c14_find_tool(&s1_tools, "Agent").expect("shape1 must keep native Agent");
        assert!(
            agent["inputSchema"]["properties"]
                .get("isolation")
                .is_none(),
            "shape1 must strip Agent.isolation: {agent}"
        );
        assert!(
            !agent["inputSchema"]["required"]
                .as_array()
                .is_some_and(|req| req.contains(&json!("isolation")))
        );
        let s1_prompt = prompt_by_tag.lock().unwrap()["shape1"].clone();
        assert!(
            s1_prompt.contains(&format!("Downstream harness working directory: {c_ws_str}")),
            "shape1 prompt missing C workspace projection: {s1_prompt}"
        );
        let s1_env = env_by_tag.lock().unwrap()["shape1"].clone();
        assert!(
            s1_env.contains(&c_ws_str) && !s1_env.contains("/local/client-a-ws"),
            "shape1 runtime context not projected to C: {s1_env}"
        );
    }
    let s1_args: Value = serde_json::from_str(
        s1_tc["function"]["arguments"]
            .as_str()
            .expect("shape1 tool args"),
    )
    .expect("parse shape1 args");
    let (_, s1_mcp_exec) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &main_sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": { "name": "Read", "arguments": s1_args }
        }),
    )
    .await;
    assert_eq!(
        s1_mcp_exec["result"]["isError"],
        json!(false),
        "s1_mcp={s1_mcp_exec}"
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 1);
    let s1_tool_text = s1_mcp_exec["result"]["content"][0]["text"]
        .as_str()
        .expect("s1 tool text")
        .to_string();
    assert!(
        !s1_tool_text.contains(remote_secret),
        "vault must redact remote output"
    );
    let s1_remote_vault_handle =
        extract_vault_handle(&s1_tool_text).expect("s1 remote vault handle");
    c14_assert_sqlite_wal_and_zero_plaintext(&main_state_dir, &[arg_secret, remote_secret]);

    main_messages.push(s1_susp.body["choices"][0]["message"].clone());
    main_messages.push(json!({
        "role": "tool",
        "tool_call_id": s1_tc["id"],
        "content": s1_tool_text
    }));
    let s1_final = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape1_tools(),
            "messages": main_messages
        }),
    )
    .await;
    assert_eq!(s1_final.status, 200, "shape1 final={}", s1_final.body);
    assert_eq!(
        s1_final.body["choices"][0]["message"]["content"],
        json!("shape1-done")
    );
    main_messages.push(json!({ "role": "assistant", "content": "shape1-done" }));

    // Shape 2: DSH single-underscore expanded (`mcp_molten_Read` + local disk tools).
    let (_, ws_bind2) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": {
                "name": "molten_workspace_bind",
                "arguments": { "workspace": "/local/dsh-shape2-ws", "plane": "plane_c" }
            }
        }),
    )
    .await;
    assert_eq!(
        ws_bind2["result"]["isError"],
        json!(false),
        "ws_bind2={ws_bind2}"
    );
    let mut s2_messages = vec![c14_env_user_msg(
        "/local/dsh-shape2-ws",
        None,
        "TAG_SHAPE2_SINGLE",
    )];
    let s2_susp = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape2_dsh_tools(),
            "messages": s2_messages
        }),
    )
    .await;
    assert_eq!(s2_susp.status, 200, "shape2 susp={}", s2_susp.body);
    assert_eq!(s2_susp.plane.as_deref(), Some("plane_c"));
    assert_eq!(
        s2_susp.body["choices"][0]["finish_reason"],
        json!("tool_calls")
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 1);
    let shape2_sid = s2_susp.session.expect("shape2_sid");
    let s2_tc = &s2_susp.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(s2_tc["function"]["name"], json!("mcp_molten_Read"));
    {
        let s2_tools = tools_by_tag.lock().unwrap()["shape2"].clone();
        for hidden in [
            "Read",
            "Write",
            "Edit",
            "Bash",
            "Glob",
            "Grep",
            "SearchWorkspace",
        ] {
            assert!(
                c14_find_tool(&s2_tools, hidden).is_none(),
                "shape2 leaked local tool {hidden}"
            );
        }
        assert!(c14_find_tool(&s2_tools, "mcp_molten_Read").is_some());
        assert!(
            prompt_by_tag.lock().unwrap()["shape2"]
                .contains(&format!("Downstream harness working directory: {c_ws_str}"))
        );
        let s2_env = env_by_tag.lock().unwrap()["shape2"].clone();
        assert!(s2_env.contains(&c_ws_str) && !s2_env.contains("/local/dsh-shape2-ws"));
    }
    let s2_args: Value =
        serde_json::from_str(s2_tc["function"]["arguments"].as_str().expect("s2 args"))
            .expect("parse s2 args");
    let (_, s2_mcp_exec) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &shape2_sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "tools/call",
            "params": { "name": "Read", "arguments": s2_args }
        }),
    )
    .await;
    assert_eq!(s2_mcp_exec["result"]["isError"], json!(false));
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 2);
    let s2_events = main_gw
        .engine
        .book
        .sync_session_events(&shape2_sid, 0, 10)
        .expect("sync shape2 events");
    assert!(
        s2_events.events.iter().any(|ev| {
            ev.seq >= 1
                && ev.plane_id.as_deref() == Some("plane_c")
                && ev.tool_name.as_deref() == Some("Read")
        }),
        "shape2 ledger missing PlaneToolExecution: {:?}",
        s2_events.events
    );
    s2_messages.push(s2_susp.body["choices"][0]["message"].clone());
    s2_messages.push(json!({
        "role": "tool",
        "tool_call_id": s2_tc["id"],
        "content": s2_mcp_exec["result"]["content"][0]["text"]
    }));
    let s2_final = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape2_dsh_tools(),
            "messages": s2_messages
        }),
    )
    .await;
    assert_eq!(s2_final.status, 200, "shape2 final={}", s2_final.body);
    assert_eq!(
        s2_final.body["choices"][0]["message"]["content"],
        json!("shape2-done")
    );

    // Shape 3: Qoder lazy-loaded catalog (`mcp_list`/`mcp_get`/`mcp_call` + catalog reminder).
    let (_, ws_bind3) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 16,
            "method": "tools/call",
            "params": {
                "name": "molten_workspace_bind",
                "arguments": { "workspace": "/local/qoder-shape3-ws", "plane": "plane_c" }
            }
        }),
    )
    .await;
    assert_eq!(ws_bind3["result"]["isError"], json!(false));
    let lazy_catalog_reminder = "<system-reminder>\nMCP tool catalog update.\n- **molten**: unified bus (prefix mcp__molten__)\n</system-reminder>";
    let mut s3_messages = vec![c14_env_user_msg(
        "/local/qoder-shape3-ws",
        Some(lazy_catalog_reminder),
        "TAG_SHAPE3_LAZY",
    )];
    let s3_susp = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape3_lazy_tools(),
            "messages": s3_messages
        }),
    )
    .await;
    assert_eq!(s3_susp.status, 200, "shape3 susp={}", s3_susp.body);
    assert_eq!(s3_susp.plane.as_deref(), Some("plane_c"));
    assert_eq!(
        s3_susp.body["choices"][0]["finish_reason"],
        json!("tool_calls")
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 2);
    let shape3_sid = s3_susp.session.expect("shape3_sid");
    let s3_tc = &s3_susp.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(s3_tc["function"]["name"], json!("mcp_call"));
    {
        let s3_tools = tools_by_tag.lock().unwrap()["shape3"].clone();
        for hidden in [
            "Read",
            "Write",
            "Edit",
            "Bash",
            "Glob",
            "Grep",
            "SearchWorkspace",
        ] {
            assert!(
                c14_find_tool(&s3_tools, hidden).is_none(),
                "shape3 leaked local tool {hidden}"
            );
        }
        assert!(c14_find_tool(&s3_tools, "mcp_list").is_some());
        assert!(c14_find_tool(&s3_tools, "mcp_get").is_some());
        assert!(c14_find_tool(&s3_tools, "mcp_call").is_some());
        assert!(
            prompt_by_tag.lock().unwrap()["shape3"]
                .contains(&format!("Downstream harness working directory: {c_ws_str}"))
        );
        let s3_env = env_by_tag.lock().unwrap()["shape3"].clone();
        assert!(s3_env.contains(&c_ws_str) && !s3_env.contains("/local/qoder-shape3-ws"));
    }
    let s3_call_args: Value =
        serde_json::from_str(s3_tc["function"]["arguments"].as_str().expect("s3 args"))
            .expect("parse s3 args");
    let (_, s3_mcp_exec) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &shape3_sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 17,
            "method": "tools/call",
            "params": {
                "name": s3_call_args["tool"],
                "arguments": s3_call_args["arguments"]
            }
        }),
    )
    .await;
    assert_eq!(s3_mcp_exec["result"]["isError"], json!(false));
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 3);
    let s3_events = main_gw
        .engine
        .book
        .sync_session_events(&shape3_sid, 0, 10)
        .expect("sync shape3 events");
    assert!(
        s3_events.events.iter().any(|ev| {
            ev.seq >= 1
                && ev.plane_id.as_deref() == Some("plane_c")
                && ev.tool_name.as_deref() == Some("Read")
        }),
        "shape3 ledger missing PlaneToolExecution: {:?}",
        s3_events.events
    );
    s3_messages.push(s3_susp.body["choices"][0]["message"].clone());
    s3_messages.push(json!({
        "role": "tool",
        "tool_call_id": s3_tc["id"],
        "content": s3_mcp_exec["result"]["content"][0]["text"]
    }));
    let s3_final = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape3_lazy_tools(),
            "messages": s3_messages
        }),
    )
    .await;
    assert_eq!(s3_final.status, 200, "shape3 final={}", s3_final.body);
    assert_eq!(
        s3_final.body["choices"][0]["message"]["content"],
        json!("shape3-done")
    );

    // -------------------------------------------------------------------------
    // 4. Native Agent container + concurrent subagent detached from 429,
    //    auto-inheriting plane_c and aggregating into parent seq ledger
    // -------------------------------------------------------------------------
    main_messages.push(c14_env_user_msg(
        "/local/client-a-ws",
        None,
        "TAG_PARENT_AGENT",
    ));
    let parent_susp = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape1_tools(),
            "messages": main_messages
        }),
    )
    .await;
    assert_eq!(parent_susp.status, 200, "parent susp={}", parent_susp.body);
    assert_eq!(parent_susp.session.as_deref(), Some(main_sid.as_str()));
    assert_eq!(
        parent_susp.body["choices"][0]["finish_reason"],
        json!("tool_calls")
    );
    let parent_tc = &parent_susp.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(parent_tc["function"]["name"], json!("Agent"));

    let (_, wait_sync) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 18,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": { "session_id": main_sid, "since_seq": 0, "activate": false }
            }
        }),
    )
    .await;
    assert_eq!(
        wait_sync["result"]["structuredContent"]["phase"],
        json!("waiting_client")
    );

    // Concurrent Explore subagent hits clean /v1/chat/completions (no @plane suffix, no session header).
    let subagent_tools = json!([
        c12_fn_tool(
            "Read",
            "Local Read",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "Glob",
            "Local Glob",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "Grep",
            "Local Grep",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "Bash",
            "Local Bash",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "SearchWorkspace",
            "Local Search",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "mcp_list",
            "List MCP",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "mcp_get",
            "Get MCP",
            json!({"type": "object", "properties": {}})
        ),
        c12_fn_tool(
            "mcp_call",
            "Call MCP",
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
    ]);
    let mut sub_messages = vec![c14_env_user_msg(
        "/local/client-a-ws",
        Some(lazy_catalog_reminder),
        "TAG_SUBAGENT_EXPLORE",
    )];
    let sub_susp = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": subagent_tools,
            "messages": sub_messages
        }),
    )
    .await;
    assert_eq!(
        sub_susp.status, 200,
        "concurrent subagent must detach from 429 busy lock: {}",
        sub_susp.body
    );
    assert_eq!(
        sub_susp.plane.as_deref(),
        Some("plane_c"),
        "subagent must auto-inherit suspended parent's plane_c"
    );
    let child_sid = sub_susp.session.expect("child_sid");
    assert_ne!(child_sid, main_sid);
    assert_eq!(
        sub_susp.body["choices"][0]["finish_reason"],
        json!("tool_calls")
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 3);
    {
        let sub_tools = tools_by_tag.lock().unwrap()["subagent_explore"].clone();
        for hidden in ["Read", "Glob", "Grep", "Bash", "SearchWorkspace"] {
            assert!(
                c14_find_tool(&sub_tools, hidden).is_none(),
                "subagent leaked local tool {hidden}"
            );
        }
        assert!(c14_find_tool(&sub_tools, "mcp_call").is_some());
        assert!(
            prompt_by_tag.lock().unwrap()["subagent_explore"]
                .contains(&format!("Downstream harness working directory: {c_ws_str}"))
        );
    }
    let sub_tc = &sub_susp.body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(sub_tc["function"]["name"], json!("mcp_call"));
    let sub_call_args: Value =
        serde_json::from_str(sub_tc["function"]["arguments"].as_str().expect("sub args"))
            .expect("parse sub args");
    let (_, sub_mcp_exec) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &child_sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 19,
            "method": "tools/call",
            "params": {
                "name": sub_call_args["tool"],
                "arguments": sub_call_args["arguments"]
            }
        }),
    )
    .await;
    assert_eq!(
        sub_mcp_exec["result"]["isError"],
        json!(false),
        "sub_mcp={sub_mcp_exec}"
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 4);
    let sub_tool_text = sub_mcp_exec["result"]["content"][0]["text"]
        .as_str()
        .expect("sub tool text")
        .to_string();
    assert!(!sub_tool_text.contains(subagent_secret));

    // Verify subagent PlaneToolExecution was aggregated into parent's monotonic seq ledger.
    let parent_events_after_sub = main_gw
        .engine
        .book
        .sync_session_events(&main_sid, 0, 50)
        .expect("sync parent events");
    assert!(
        parent_events_after_sub.events.iter().any(|ev| {
            ev.plane_id.as_deref() == Some("plane_c")
                && ev.tool_name.as_deref() == Some("Bash")
                && ev.subagent_session_id.as_deref() == Some(child_sid.as_str())
        }),
        "parent ledger missing aggregated subagent PlaneToolExecution: {:?}",
        parent_events_after_sub.events
    );
    c14_assert_sqlite_wal_and_zero_plaintext(
        &main_state_dir,
        &[arg_secret, remote_secret, subagent_secret],
    );

    // Resume and complete subagent turn, then resume and complete parent Agent turn.
    sub_messages.push(sub_susp.body["choices"][0]["message"].clone());
    sub_messages.push(json!({
        "role": "tool",
        "tool_call_id": sub_tc["id"],
        "content": sub_tool_text
    }));
    let sub_final = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": subagent_tools,
            "messages": sub_messages
        }),
    )
    .await;
    assert_eq!(sub_final.status, 200, "sub final={}", sub_final.body);
    assert_eq!(
        sub_final.body["choices"][0]["message"]["content"],
        json!("subagent-done")
    );

    main_messages.push(parent_susp.body["choices"][0]["message"].clone());
    main_messages.push(json!({
        "role": "tool",
        "tool_call_id": parent_tc["id"],
        "content": "subagent-done"
    }));
    let parent_final = c12_post_chat(
        &client,
        &chat_url,
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": c14_shape1_tools(),
            "messages": main_messages
        }),
    )
    .await;
    assert_eq!(
        parent_final.status, 200,
        "parent final={}",
        parent_final.body
    );
    assert_eq!(
        parent_final.body["choices"][0]["message"]["content"],
        json!("parent-agent-done")
    );
    main_messages.push(json!({ "role": "assistant", "content": "parent-agent-done" }));

    // -------------------------------------------------------------------------
    // 5. Empty-store external client direct POST /v1/mcp auto-creates session + Vault redaction
    // -------------------------------------------------------------------------
    let ext_state_dir = tmp.path().join("ext_empty_state");
    let ext_noop_script: PromptScript = Arc::new(|_sess, _blocks, _cb| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "unused".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let ext_driver = MockHarnessDriver::new(false, ext_noop_script);
    let mut ext_gw =
        C14Gateway::start(ext_state_dir.clone(), C14_KEY, ext_driver, "claude-code").await;
    let ext_mcp_url = format!("{}/v1/mcp", ext_gw.base_url());
    let (_, ext_up) = c14_post_mcp(
        &client,
        &ext_mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "molten_plane_upsert",
                "arguments": {
                    "id": "plane_c",
                    "endpoint_url": plane_c_endpoint
                }
            }
        }),
    )
    .await;
    assert_eq!(ext_up["result"]["isError"], json!(false));

    let ext_secret = "sk-ant-api03-supersecretvalue1234567890";
    let (_, ext_call) = c14_post_mcp(
        &client,
        &ext_mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "Read",
                "arguments": {
                    "_molten_plane": "plane_c",
                    "file_path": format!("{c_ws_str}/secret.txt"),
                    "note": ext_secret
                }
            }
        }),
    )
    .await;
    assert_eq!(
        ext_call["result"]["isError"],
        json!(false),
        "ext_call={ext_call}"
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 5);
    assert!(
        !ext_call.to_string().contains(ext_secret) && !ext_call.to_string().contains(remote_secret),
        "external MCP response leaked secret: {ext_call}"
    );
    c14_assert_sqlite_wal_and_zero_plaintext(&ext_state_dir, &[ext_secret, remote_secret]);
    let ext_conn =
        rusqlite::Connection::open(ext_state_dir.join("state.db")).expect("open ext state.db");
    let ext_event_count: i64 = ext_conn
        .query_row(
            "SELECT COUNT(*) FROM session_events WHERE seq >= 1",
            [],
            |row| row.get(0),
        )
        .expect("count ext session_events");
    assert!(
        ext_event_count >= 1,
        "empty store did not persist auto-created session event seq >= 1 (count={ext_event_count})"
    );
    drop(ext_conn);
    ext_gw.stop().await;

    // -------------------------------------------------------------------------
    // 6. Pull-mode since_seq sync, HTTP events, CLI status/sessions,
    //    activate=true 409 session_preempted graft takeover, & cold ClaudeCode replay
    // -------------------------------------------------------------------------
    let (_, sync_p1) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": {
                    "session_id": main_sid,
                    "since_seq": 0,
                    "limit": 2,
                    "activate": false
                }
            }
        }),
    )
    .await;
    let sc_p1 = &sync_p1["result"]["structuredContent"];
    assert_eq!(sc_p1["sessionId"], json!(main_sid));
    assert_eq!(sc_p1["phase"], json!("idle"));
    let expected_latest_seq = sc_p1["latestSeq"].as_u64().expect("latestSeq");
    assert!(
        expected_latest_seq >= 3,
        "expected >= 3 monotonic events on main_sid: {sc_p1}"
    );
    assert_eq!(sc_p1["events"].as_array().map(Vec::len), Some(2));
    assert_eq!(sc_p1["nextSinceSeq"], json!(2));
    assert_eq!(sc_p1["hasMore"], json!(true));
    assert!(sc_p1["activation"].is_null());

    let (_, sync_p2) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 21,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": {
                    "session_id": main_sid,
                    "since_seq": 2,
                    "limit": 50,
                    "activate": false
                }
            }
        }),
    )
    .await;
    let sc_p2 = &sync_p2["result"]["structuredContent"];
    assert_eq!(sc_p2["hasMore"], json!(false));
    assert_eq!(sc_p2["nextSinceSeq"], json!(expected_latest_seq));
    let p2_seqs: Vec<u64> = sc_p2["events"]
        .as_array()
        .expect("p2 events")
        .iter()
        .filter_map(|e| e["seq"].as_u64())
        .collect();
    assert!(
        p2_seqs.windows(2).all(|w| w[1] > w[0]),
        "non-monotonic seqs: {p2_seqs:?}"
    );
    assert_eq!(p2_seqs.last().copied(), Some(expected_latest_seq));

    let http_events_resp = client
        .get(format!(
            "{hub_base}/v1/sessions/{main_sid}/events?since_seq=0"
        ))
        .bearer_auth(C14_KEY)
        .send()
        .await
        .expect("GET /v1/sessions/:id/events");
    assert_eq!(http_events_resp.status().as_u16(), 200);
    let http_events: Value = http_events_resp.json().await.expect("events json");
    assert_eq!(http_events["latestSeq"], json!(expected_latest_seq));

    // CLI `molten status --json` and `molten sessions --json` expose live phase, latestSeq, harnessState.
    let status_out = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["status", "--json"])
        .arg("--dir")
        .arg(&main_state_dir)
        .env("HOME", &fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .output()
        .await
        .expect("run molten status --json");
    assert!(
        status_out.status.success(),
        "molten status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: Value = serde_json::from_slice(&status_out.stdout).expect("parse status json");
    assert_eq!(
        status_json["server"],
        json!("running"),
        "molten status must reach live hub: {status_json}"
    );
    let status_branch = status_json["branches"]
        .as_array()
        .expect("status branches")
        .iter()
        .find(|b| b["sessionId"] == json!(main_sid))
        .expect("main_sid in status branches");
    assert_eq!(status_branch["phase"], json!("idle"));
    assert_eq!(status_branch["latestSeq"], json!(expected_latest_seq));
    let status_plane = status_json["executionPlanes"]["planes"]
        .as_array()
        .expect("status planes")
        .iter()
        .find(|p| p["id"] == json!("plane_c"))
        .expect("plane_c in status planes");
    assert!(
        matches!(
            status_plane["harnessState"].as_str(),
            Some("cold" | "waking" | "warm_idle" | "busy")
        ),
        "unexpected harnessState in status: {status_plane}"
    );

    let sessions_out = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"))
        .args(["sessions", "--json"])
        .arg("--dir")
        .arg(&main_state_dir)
        .env("HOME", &fake_home)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .env_remove("MOLTEN_DIR")
        .env_remove("BRIDGE_DIR")
        .output()
        .await
        .expect("run molten sessions --json");
    assert!(
        sessions_out.status.success(),
        "molten sessions failed: {}",
        String::from_utf8_lossy(&sessions_out.stderr)
    );
    let sessions_json: Value =
        serde_json::from_slice(&sessions_out.stdout).expect("parse sessions json");
    let sess_entry = sessions_json["sessions"]
        .as_array()
        .expect("sessions array")
        .iter()
        .find(|s| s["sessionId"] == json!(main_sid))
        .expect("main_sid in sessions list");
    assert_eq!(sess_entry["phase"], json!("idle"));
    assert_eq!(sess_entry["latestSeq"], json!(expected_latest_seq));

    // Preempt in-flight control endpoint 1 via activate=true + x-molten-client-scope graft takeover.
    let mut hold_messages = main_messages.clone();
    hold_messages.push(c14_env_user_msg(
        "/local/client-a-ws",
        None,
        "TAG_HOLD_PREEMPT",
    ));
    let client_for_hold = client.clone();
    let chat_url_for_hold = chat_url.clone();
    let hold_task = tokio::spawn(async move {
        c12_post_chat(
            &client_for_hold,
            &chat_url_for_hold,
            C14_KEY,
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "tools": c14_shape1_tools(),
                "messages": hold_messages
            }),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), hold_entered_rx)
        .await
        .expect("hold turn did not enter reasoning")
        .expect("hold entered sender dropped");

    let (_, takeover_sync) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-client-scope", "mobile-scope-takeover")],
        json!({
            "jsonrpc": "2.0",
            "id": 22,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": {
                    "session_id": main_sid,
                    "since_seq": expected_latest_seq,
                    "activate": true
                }
            }
        }),
    )
    .await;
    assert_eq!(
        takeover_sync["result"]["isError"],
        json!(false),
        "takeover={takeover_sync}"
    );
    let act_sc = &takeover_sync["result"]["structuredContent"]["activation"];
    assert_eq!(act_sc["activated"], json!(true));
    assert_eq!(act_sc["preemptedInFlight"], json!(true));
    assert_eq!(act_sc["graftedClientScope"], json!("mobile-scope-takeover"));

    let displaced = tokio::time::timeout(Duration::from_secs(3), hold_task)
        .await
        .expect("displaced control 1 did not return promptly")
        .expect("hold_task join");
    assert_eq!(
        displaced.status, 409,
        "displaced control 1 must receive 409: {}",
        displaced.body
    );
    assert!(
        displaced.body.to_string().contains("session_preempted"),
        "409 body must contain session_preempted: {}",
        displaced.body
    );
    let _ = hold_release_tx.send(());

    // Control endpoint 2 posts directly to clean /v1/chat/completions with grafted scope header.
    let grafted_reply = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C14_KEY,
        &[("x-molten-client-scope", "mobile-scope-takeover")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "TAG_TAKEOVER_FOLLOWUP" }]
        }),
    )
    .await;
    assert_eq!(grafted_reply.status, 200, "grafted={}", grafted_reply.body);
    assert_eq!(
        grafted_reply.session.as_deref(),
        Some(main_sid.as_str()),
        "grafted control 2 must continue original session via clean /v1 URL"
    );
    assert_eq!(
        grafted_reply.body["choices"][0]["message"]["content"],
        json!("takeover-followup-ok")
    );
    main_gw.stop().await;
    drop(main_gw);

    // Verify Vault AEAD handles persisted in state.db survive a full restart without plaintext leakage.
    let vault_conn =
        rusqlite::Connection::open(main_state_dir.join("state.db")).expect("open main state.db");
    let vault_handle_count: i64 = vault_conn
        .query_row("SELECT COUNT(*) FROM vault_handles", [], |row| row.get(0))
        .expect("count vault_handles");
    assert!(
        vault_handle_count >= 1,
        "expected persisted vault_handles >= 1 in main state.db, got {vault_handle_count}"
    );
    drop(vault_conn);
    c14_assert_sqlite_wal_and_zero_plaintext(
        &main_state_dir,
        &[arg_secret, remote_secret, subagent_secret],
    );

    let mut rehyd_gw = C14Gateway::start(
        main_state_dir.clone(),
        C14_KEY,
        c14_noop_driver("vault-restarted"),
        "claude-code",
    )
    .await;
    let rehyd_mcp_url = format!("{}/v1/mcp", rehyd_gw.base_url());
    let (_, rehyd_res) = c14_post_mcp(
        &client,
        &rehyd_mcp_url,
        C14_KEY,
        &[
            ("x-molten-session-id", &main_sid),
            ("x-molten-plane", "plane_c"),
        ],
        json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": format!("rehyd:{s1_remote_vault_handle}") }
            }
        }),
    )
    .await;
    assert_eq!(
        rehyd_res["result"]["isError"],
        json!(false),
        "vault rehydrate call failed after restart: {rehyd_res}"
    );
    assert!(
        !rehyd_res.to_string().contains(remote_secret),
        "rehydrated tool reply leaked plaintext secret to client: {rehyd_res}"
    );
    {
        let calls = plane_c.calls.lock().unwrap();
        let (last_tool, last_args) = calls.last().expect("plane_c received rehydrated call");
        assert_eq!(last_tool, "WakeEcho");
        assert_eq!(
            last_args["text"],
            json!(format!("rehyd:{remote_secret}")),
            "restarted gateway failed to rehydrate persisted vault handle from SQLite AEAD"
        );
    }
    rehyd_gw.stop().await;
    drop(rehyd_gw);

    // Cold ClaudeCodeHarnessDriver takeover with empty driver_known_sessions replays full history.
    let cold_state_dir = tmp.path().join("cold_replay_state");
    let cold_ws_dir = tmp.path().join("cold_replay_ws");
    fs::create_dir_all(&cold_ws_dir).expect("create cold_ws_dir");
    let seed_script: PromptScript = Arc::new(|_sess, _blocks, _cb| {
        Box::pin(async {
            Ok(PromptOutcome {
                response: "origin-reply-9042".into(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    let mut seed_gw = C14Gateway::start(
        cold_state_dir.clone(),
        C14_KEY,
        MockHarnessDriver::new(false, seed_script),
        "claude-code",
    )
    .await;
    let seed_reply = c12_post_chat(
        &client,
        &format!("{}/v1/chat/completions", seed_gw.base_url()),
        C14_KEY,
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "origin-cold-anchor-9042" }]
        }),
    )
    .await;
    assert_eq!(seed_reply.status, 200, "seed={}", seed_reply.body);
    let cold_origin_sid = seed_reply.session.expect("cold_origin_sid");
    seed_gw
        .engine
        .book
        .bind_client_scope_to_session("cold-replay-scope", &cold_origin_sid)
        .expect("bind cold-replay-scope");
    seed_gw.stop().await;
    assert!(
        !cold_state_dir.join("claude-known-sessions.json").exists(),
        "cold takeover must start without legacy claude-known-sessions.json"
    );
    let cold_pre_conn =
        rusqlite::Connection::open(cold_state_dir.join("state.db")).expect("open cold state.db");
    let cold_known_before: i64 = cold_pre_conn
        .query_row("SELECT COUNT(*) FROM driver_known_sessions", [], |row| {
            row.get(0)
        })
        .expect("count driver_known_sessions before cold takeover");
    assert_eq!(
        cold_known_before, 0,
        "cold takeover must start with empty driver_known_sessions"
    );
    drop(cold_pre_conn);

    let captured_prompt_path = tmp.path().join("cold_claude_prompt.txt");
    let fake_claude_path = tmp.path().join("fake-claude-c14.sh");
    fs::write(
        &fake_claude_path,
        "#!/bin/sh\n\
         cat > \"$C14_CAPTURE_PROMPT\"\n\
         printf '%s\\n' '{\"type\":\"result\",\"result\":\"cold-replayed-ok\",\"is_error\":false}'\n",
    )
    .expect("write fake claude script");
    chmod_executable(&fake_claude_path);

    let cold_molten_cfg = MoltenConfig {
        upstream: "claude-code".into(),
        ..Default::default()
    };
    let cold_claude_cfg = molten_core::config::ClaudeDriverConfig {
        bin: fake_claude_path.to_string_lossy().to_string(),
        models: vec!["claude-sonnet-4-6".to_string()],
        ..Default::default()
    };
    let cold_extra_env = HashMap::from([(
        "C14_CAPTURE_PROMPT".to_string(),
        captured_prompt_path.to_string_lossy().to_string(),
    )]);
    let cold_driver = molten_drivers::claude_code::ClaudeCodeHarnessDriver::new(
        &cold_molten_cfg,
        &cold_claude_cfg,
        cold_state_dir.clone(),
        cold_ws_dir,
        cold_extra_env,
    );
    let mut cold_gw = C14Gateway::start(
        cold_state_dir.clone(),
        C14_KEY,
        Arc::new(cold_driver),
        "claude-code",
    )
    .await;
    let cold_reply = c14_post_chat_with_headers(
        &client,
        &format!("{}/v1/chat/completions", cold_gw.base_url()),
        C14_KEY,
        &[("x-molten-client-scope", "cold-replay-scope")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "after-cold-takeover-ping" }]
        }),
    )
    .await;
    assert_eq!(cold_reply.status, 200, "cold reply={}", cold_reply.body);
    assert_eq!(
        cold_reply.body["choices"][0]["message"]["content"],
        json!("cold-replayed-ok")
    );
    let replayed_prompt =
        fs::read_to_string(&captured_prompt_path).expect("read captured cold claude prompt");
    assert!(
        replayed_prompt.contains("origin-cold-anchor-9042")
            && replayed_prompt.contains("origin-reply-9042")
            && replayed_prompt.contains("after-cold-takeover-ping"),
        "cold ClaudeCodeHarnessDriver takeover lost prior history: {replayed_prompt}"
    );
    cold_gw.stop().await;
    let cold_post_conn =
        rusqlite::Connection::open(cold_state_dir.join("state.db")).expect("open cold state.db");
    let cold_known_after: i64 = cold_post_conn
        .query_row("SELECT COUNT(*) FROM driver_known_sessions", [], |row| {
            row.get(0)
        })
        .expect("count driver_known_sessions after cold takeover");
    assert!(
        cold_known_after >= 1,
        "cold takeover must record session in driver_known_sessions, got {cold_known_after}"
    );
    drop(cold_post_conn);
    if let Ok(entries) = fs::read_dir(&cold_state_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            assert!(
                !(name.starts_with("claude-known-sessions") && name.ends_with(".json")),
                "legacy driver known sessions file must not exist after cold takeover: {name}"
            );
        }
    }

    // -------------------------------------------------------------------------
    // 7. Local `molten mcp` stdio silent auto-wake restores persisted fabric & executes on C
    // -------------------------------------------------------------------------
    let wake_state_dir = tmp.path().join("autowake_state");
    fs::create_dir_all(&wake_state_dir).expect("create wake_state_dir");
    let wake_port = c13_free_port();
    let wake_hub = format!("http://127.0.0.1:{wake_port}");
    c14_write_wake_config(&wake_state_dir, wake_port, "plane_c_wake");
    c14_seed_wake_state_db(&wake_state_dir, "plane_c_wake", &plane_c_endpoint);

    let pid_file = wake_state_dir.join("autowake-serve.pid");
    let pid_guard = C14PidGuard(pid_file.clone());
    let before_wake_exec = plane_c.exec_count.load(Ordering::SeqCst);

    let stdin_payload = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-03-26\",\"capabilities\":{}}}\n",
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"WakeEcho\",\"arguments\":{\"text\":\"autowake-ping\"}}}\n"
    );
    let mcp_output = c14_run_mcp_child(&wake_state_dir, &fake_home, &wake_hub, stdin_payload).await;
    assert!(
        mcp_output.status.success(),
        "molten mcp failed: stderr={} autowake_log={}",
        String::from_utf8_lossy(&mcp_output.stderr),
        fs::read_to_string(wake_state_dir.join("autowake-serve.log")).unwrap_or_default()
    );

    let mcp_stdout = String::from_utf8(mcp_output.stdout).expect("utf8 mcp stdout");
    let lines: Vec<&str> = mcp_stdout.lines().collect();
    assert_eq!(
        lines.len(),
        3,
        "molten mcp stdout must carry pure JSON-RPC replies without log pollution: {mcp_stdout:?}"
    );
    let wake_init: Value = serde_json::from_str(lines[0]).expect("parse wake init");
    assert_eq!(wake_init["id"], json!(1));
    let wake_list: Value = serde_json::from_str(lines[1]).expect("parse wake tools/list");
    assert_eq!(wake_list["id"], json!(2));
    let wake_tool_names = tool_names_from_list(&wake_list["result"]);
    assert!(
        wake_tool_names.contains(&"WakeEcho".to_string())
            && wake_tool_names.contains(&"molten_session_sync".to_string()),
        "autowake hub did not restore persisted plane catalog: {wake_tool_names:?}"
    );
    let wake_call: Value = serde_json::from_str(lines[2]).expect("parse wake tools/call");
    assert_eq!(wake_call["id"], json!(3));
    assert_eq!(
        wake_call["result"]["isError"],
        json!(false),
        "wake_call={wake_call}"
    );
    assert!(
        wake_call["result"]["content"][0]["text"]
            .as_str()
            .is_some_and(|t| t.contains("wake_echo:autowake-ping")),
        "unexpected wake_call text: {wake_call}"
    );
    assert_eq!(
        plane_c.exec_count.load(Ordering::SeqCst),
        before_wake_exec + 1
    );
    assert!(
        !plane_c.calls.lock().unwrap().is_empty(),
        "plane_c calls log should be non-empty"
    );
    c14_assert_autowake_flock_unlocked(&wake_state_dir);

    // Explicitly terminate and reap the background autowake `molten serve` daemon.
    assert!(
        pid_file.is_file(),
        "autowake-serve.pid must exist after autowake"
    );
    let reaped_pid = pid_guard
        .stop_and_wait()
        .expect("autowake-serve.pid must contain valid pid");
    let still_alive = Command::new("kill")
        .args(["-0", &reaped_pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    assert!(
        !still_alive,
        "autowake molten serve pid {reaped_pid} must be terminated and reaped before test exit"
    );

    // Concurrent dual `molten mcp` auto-wake must elect a single live `molten serve` instance.
    let wake_conc_dir = tmp.path().join("autowake_concurrent_state");
    fs::create_dir_all(&wake_conc_dir).expect("create wake_conc_dir");
    let wake_conc_port = c13_free_port();
    let wake_conc_hub = format!("http://127.0.0.1:{wake_conc_port}");
    c14_write_wake_config(&wake_conc_dir, wake_conc_port, "plane_c_wake");
    c14_seed_wake_state_db(&wake_conc_dir, "plane_c_wake", &plane_c_endpoint);

    let conc_pid_file = wake_conc_dir.join("autowake-serve.pid");
    let conc_pid_guard = C14PidGuard(conc_pid_file.clone());
    let conc_payload = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-03-26\",\"capabilities\":{}}}\n",
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n"
    );
    let (conc_out_a, conc_out_b) = tokio::join!(
        c14_run_mcp_child(&wake_conc_dir, &fake_home, &wake_conc_hub, conc_payload),
        c14_run_mcp_child(&wake_conc_dir, &fake_home, &wake_conc_hub, conc_payload),
    );
    for (label, out) in [("client_a", conc_out_a), ("client_b", conc_out_b)] {
        assert!(
            out.status.success(),
            "concurrent autowake {label} failed: stderr={} log={}",
            String::from_utf8_lossy(&out.stderr),
            fs::read_to_string(wake_conc_dir.join("autowake-serve.log")).unwrap_or_default()
        );
        let stdout = String::from_utf8(out.stdout).expect("utf8 concurrent mcp stdout");
        let conc_lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(conc_lines.len(), 2, "{label} stdout={stdout:?}");
        let list_doc: Value = serde_json::from_str(conc_lines[1]).expect("parse conc tools/list");
        let names = tool_names_from_list(&list_doc["result"]);
        assert!(
            names.contains(&"WakeEcho".to_string())
                && names.contains(&"molten_session_sync".to_string()),
            "concurrent {label} missing restored tools: {names:?}"
        );
    }
    let conc_pid_raw = fs::read_to_string(&conc_pid_file).expect("read concurrent autowake pid");
    let conc_pid: u32 = conc_pid_raw.trim().parse().expect("parse concurrent pid");
    let conc_alive = Command::new("kill")
        .args(["-0", &conc_pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    assert!(
        conc_alive,
        "concurrent autowake must leave single live molten serve pid {conc_pid}"
    );
    c14_assert_autowake_flock_unlocked(&wake_conc_dir);
    let conc_reaped_pid = conc_pid_guard
        .stop_and_wait()
        .expect("stop concurrent autowake serve");
    assert_eq!(conc_reaped_pid, conc_pid);
    let conc_still_alive = Command::new("kill")
        .args(["-0", &conc_reaped_pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    assert!(
        !conc_still_alive,
        "concurrent autowake serve pid {conc_reaped_pid} must be reaped before test exit"
    );

    plane_c.stop().await;

    // -------------------------------------------------------------------------
    // 8. Long session (>2048 events), native ssh-key verify, and release binary gate
    // -------------------------------------------------------------------------
    c14_verify_long_session_events_pagination(tmp.path(), &client).await;
    c14_verify_ssh_native_verify_without_ssh_keygen(tmp.path(), &fake_home, &client).await;
    c14_verify_release_binary_budget_and_dylibs();
}

fn c14_noop_driver(reply: &'static str) -> Arc<dyn ReasoningDriver> {
    let script: PromptScript = Arc::new(move |_sess, _blocks, _cb| {
        Box::pin(async move {
            Ok(PromptOutcome {
                response: reply.to_string(),
                stop_reason: Some("end_turn".into()),
                usage: None,
                image_direct_supported: None,
            })
        })
    });
    MockHarnessDriver::new(false, script)
}

async fn c14_get_json_with_key(client: &reqwest::Client, url: &str, key: &str) -> (u16, Value) {
    let resp = client
        .get(url)
        .bearer_auth(key)
        .send()
        .await
        .unwrap_or_else(|err| panic!("GET {url} failed: {err}"));
    let status = resp.status().as_u16();
    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
    (status, body)
}

async fn c14_upsert_plane(
    client: &reqwest::Client,
    mcp_url: &str,
    plane_id: &str,
    endpoint_url: &str,
) -> (u16, Value) {
    c14_post_mcp(
        client,
        mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "molten_plane_upsert",
                "arguments": {
                    "id": plane_id,
                    "endpoint_url": endpoint_url
                }
            }
        }),
    )
    .await
}

async fn c14_bind_plane(
    client: &reqwest::Client,
    mcp_url: &str,
    session_id: &str,
    plane_id: &str,
) -> (u16, Value) {
    c14_post_mcp(
        client,
        mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "molten_session_bind_planes",
                "arguments": {
                    "session_id": session_id,
                    "planes": [plane_id]
                }
            }
        }),
    )
    .await
}

async fn c14_sync_session(
    client: &reqwest::Client,
    mcp_url: &str,
    headers: &[(&str, &str)],
    arguments: Value,
) -> (u16, Value) {
    c14_post_mcp(
        client,
        mcp_url,
        C14_KEY,
        headers,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": arguments
            }
        }),
    )
    .await
}

#[tokio::test]
async fn c14_metadata_ab_new_session_isolation_and_first_turn_sync() {
    let tmp = tempdir().expect("c14 meta ab tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let mut plane_c = C14MockPlaneC::spawn(
        c_ws,
        "sk-ant-api03-metaremotesecret111111".to_string(),
        "sk-ant-api03-metasubsecret222222".to_string(),
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");

    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("seed-meta-ok"),
        "claude-code",
    )
    .await;
    let hub_base = gw.base_url();
    let mcp_url = format!("{hub_base}/v1/mcp");
    let plane_mcp_url = format!("{hub_base}/v1/planes/plane_c/mcp");

    let (_, up_res) = c14_upsert_plane(&client, &mcp_url, "plane_c", &plane_c.url).await;
    assert_eq!(up_res["result"]["isError"], json!(false), "upsert={up_res}");

    let seed_reply = c14_post_chat_with_headers(
        &client,
        &format!("{hub_base}/v1/chat/completions"),
        C14_KEY,
        &[("x-molten-client-scope", "c14-meta-seed-scope")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "seed latest session" }]
        }),
    )
    .await;
    assert_eq!(seed_reply.status, 200, "seed={}", seed_reply.body);
    let seed_sid = seed_reply.session.expect("seed_sid");
    let (_, seed_sync_before) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": seed_sid, "since_seq": 0, "limit": 50 }),
    )
    .await;
    assert_eq!(
        seed_sync_before["result"]["isError"],
        json!(false),
        "seed_sync_before={seed_sync_before}"
    );
    let seed_base_seq = seed_sync_before["result"]["structuredContent"]["latestSeq"]
        .as_u64()
        .unwrap_or(0);

    let cases = [
        (
            "c14-meta-a",
            "alpha-only",
            mcp_url.as_str(),
            vec![("x-molten-plane", "plane_c")],
        ),
        (
            "c14-meta-b",
            "beta-only",
            mcp_url.as_str(),
            vec![
                ("x-molten-plane", "plane_c"),
                ("x-claude-code-session-id", "scope-unmatched-c14-b"),
            ],
        ),
        (
            "c14-plane-meta-a",
            "plane-gamma-only",
            plane_mcp_url.as_str(),
            vec![],
        ),
        (
            "c14-plane-meta-b",
            "plane-delta-only",
            plane_mcp_url.as_str(),
            vec![],
        ),
    ];

    for (idx, (meta_sid, marker, url, headers)) in cases.iter().enumerate() {
        let (_, call_res) = c14_post_mcp(
            &client,
            url,
            C14_KEY,
            headers,
            json!({
                "jsonrpc": "2.0",
                "id": 100 + idx,
                "method": "tools/call",
                "params": {
                    "name": "WakeEcho",
                    "arguments": { "text": marker },
                    "_meta": { "sessionId": meta_sid }
                }
            }),
        )
        .await;
        assert_eq!(
            call_res["result"]["isError"],
            json!(false),
            "meta call {meta_sid} failed: {call_res}"
        );
    }
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 4);

    let markers: Vec<&str> = cases.iter().map(|(_, marker, _, _)| *marker).collect();
    for phase in ["before_restart", "after_restart"] {
        if phase == "after_restart" {
            gw.stop().await;
            gw = C14Gateway::start(
                state_dir.clone(),
                C14_KEY,
                c14_noop_driver("seed-meta-restarted"),
                "claude-code",
            )
            .await;
        }
        let cur_hub = gw.base_url();
        let cur_mcp = format!("{cur_hub}/v1/mcp");

        let (_, seed_sync) = c14_sync_session(
            &client,
            &cur_mcp,
            &[],
            json!({ "session_id": seed_sid, "since_seq": 0, "limit": 50 }),
        )
        .await;
        assert_eq!(
            seed_sync["result"]["isError"],
            json!(false),
            "{phase} seed_sync={seed_sync}"
        );
        let seed_sc = &seed_sync["result"]["structuredContent"];
        assert_eq!(
            seed_sc["latestSeq"],
            json!(seed_base_seq),
            "{phase} seed session seq polluted: {seed_sc}"
        );
        let seed_events_text = seed_sc["events"].to_string();
        for marker in &markers {
            assert!(
                !seed_events_text.contains(marker),
                "{phase} seed session leaked {marker}: {seed_sc}"
            );
        }

        for (meta_sid, own_marker, _, _) in &cases {
            let (_, mcp_sync) = c14_sync_session(
                &client,
                &cur_mcp,
                &[],
                json!({ "session_id": meta_sid, "since_seq": 0, "limit": 20 }),
            )
            .await;
            assert_eq!(
                mcp_sync["result"]["isError"],
                json!(false),
                "{phase} mcp sync {meta_sid}={mcp_sync}"
            );
            let sc = &mcp_sync["result"]["structuredContent"];
            assert_eq!(sc["sessionId"], json!(meta_sid), "{phase} mcp {meta_sid}");
            assert_eq!(sc["latestSeq"], json!(1), "{phase} mcp {meta_sid}: {sc}");
            assert_eq!(
                sc["events"].as_array().map(Vec::len),
                Some(1),
                "{phase} mcp {meta_sid}: {sc}"
            );
            let ev_text = sc["events"].to_string();
            assert!(
                ev_text.contains(own_marker),
                "{phase} mcp {meta_sid} missing {own_marker}: {sc}"
            );
            for other in &markers {
                if other != own_marker {
                    assert!(
                        !ev_text.contains(other),
                        "{phase} mcp {meta_sid} leaked {other}: {sc}"
                    );
                }
            }

            let (rest_st, rest_doc) = c14_get_json_with_key(
                &client,
                &format!("{cur_hub}/v1/sessions/{meta_sid}/events?since_seq=0&limit=20"),
                C14_KEY,
            )
            .await;
            assert_eq!(rest_st, 200, "{phase} rest events {meta_sid}: {rest_doc}");
            assert_eq!(rest_doc["sessionId"], json!(meta_sid));
            assert_eq!(rest_doc["latestSeq"], json!(1));
            let rest_text = rest_doc["events"].to_string();
            assert!(
                rest_text.contains(own_marker),
                "{phase} rest {meta_sid} missing {own_marker}: {rest_doc}"
            );
        }
    }

    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 4);
    gw.stop().await;
    plane_c.stop().await;
}

#[tokio::test]
async fn c14_takeover_empty_and_full_page_boundaries_and_restart() {
    let tmp = tempdir().expect("c14 takeover tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let mut plane_c = C14MockPlaneC::spawn(
        c_ws,
        "sk-ant-api03-takeoverremote111111".to_string(),
        "sk-ant-api03-takeoversub222222".to_string(),
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");

    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("takeover-ok"),
        "claude-code",
    )
    .await;
    let hub_base = gw.base_url();
    let mcp_url = format!("{hub_base}/v1/mcp");

    let (_, up_res) = c14_upsert_plane(&client, &mcp_url, "plane_c", &plane_c.url).await;
    assert_eq!(up_res["result"]["isError"], json!(false), "upsert={up_res}");

    let seed = c14_post_chat_with_headers(
        &client,
        &format!("{hub_base}/v1/chat/completions"),
        C14_KEY,
        &[("x-molten-client-scope", "c14-takeover-origin")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "origin turn" }]
        }),
    )
    .await;
    assert_eq!(seed.status, 200, "seed={}", seed.body);
    let main_sid = seed.session.expect("main_sid");

    let (_, bind_res) = c14_bind_plane(&client, &mcp_url, &main_sid, "plane_c").await;
    assert_eq!(
        bind_res["result"]["isError"],
        json!(false),
        "bind={bind_res}"
    );

    for idx in 1..=3 {
        let (_, call_res) = c14_post_mcp(
            &client,
            &mcp_url,
            C14_KEY,
            &[("x-molten-session-id", &main_sid)],
            json!({
                "jsonrpc": "2.0",
                "id": 10 + idx,
                "method": "tools/call",
                "params": {
                    "name": "WakeEcho",
                    "arguments": { "text": format!("ev-{idx}") }
                }
            }),
        )
        .await;
        assert_eq!(
            call_res["result"]["isError"],
            json!(false),
            "echo {idx}={call_res}"
        );
    }
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 3);

    let (_, pre_sync) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": main_sid, "since_seq": 0, "limit": 50 }),
    )
    .await;
    let base_seq = pre_sync["result"]["structuredContent"]["latestSeq"]
        .as_u64()
        .expect("base_seq");
    assert!(base_seq >= 3, "expected >= 3 events: {pre_sync}");

    // 1. Full-page takeover via `latest` alias: must keep page snapshot full and advance latestSeq.
    let full_since = base_seq - 2;
    let (_, full_res) = c14_sync_session(
        &client,
        &mcp_url,
        &[("x-molten-client-scope", "c14-scope-full")],
        json!({
            "session_id": "latest",
            "since_seq": full_since,
            "limit": 2,
            "activate": true
        }),
    )
    .await;
    assert_eq!(
        full_res["result"]["isError"],
        json!(false),
        "full_res={full_res}"
    );
    let full_sc = &full_res["result"]["structuredContent"];
    assert_eq!(full_sc["sessionId"], json!(main_sid));
    assert_eq!(full_sc["sinceSeq"], json!(full_since));
    assert_eq!(full_sc["latestSeq"], json!(base_seq + 1));
    assert_eq!(full_sc["nextSinceSeq"], json!(base_seq));
    assert_eq!(full_sc["hasMore"], json!(true));
    assert_eq!(full_sc["events"].as_array().map(Vec::len), Some(2));
    assert_eq!(full_sc["events"][0]["seq"], json!(full_since + 1));
    assert_eq!(full_sc["events"][1]["seq"], json!(base_seq));
    assert_eq!(full_sc["activation"]["activated"], json!(true));
    assert_eq!(
        full_sc["activation"]["graftedClientScope"],
        json!("c14-scope-full")
    );

    let (_, tail_res) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({
            "session_id": main_sid,
            "since_seq": base_seq,
            "limit": 2,
            "activate": false
        }),
    )
    .await;
    let tail_sc = &tail_res["result"]["structuredContent"];
    assert_eq!(tail_sc["hasMore"], json!(false));
    assert_eq!(tail_sc["latestSeq"], json!(base_seq + 1));
    assert_eq!(tail_sc["nextSinceSeq"], json!(base_seq + 1));
    assert_eq!(tail_sc["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(tail_sc["events"][0]["seq"], json!(base_seq + 1));
    assert_eq!(tail_sc["events"][0]["kind"], json!("session_preempted"));

    // 2. Empty-page takeover at exact cursor (MCP via `latest`).
    let cur1 = base_seq + 1;
    let (_, empty_mcp_res) = c14_sync_session(
        &client,
        &mcp_url,
        &[("x-molten-client-scope", "c14-scope-empty-mcp")],
        json!({
            "session_id": "latest",
            "since_seq": cur1,
            "limit": 2,
            "activate": true
        }),
    )
    .await;
    assert_eq!(
        empty_mcp_res["result"]["isError"],
        json!(false),
        "empty_mcp_res={empty_mcp_res}"
    );
    let em_sc = &empty_mcp_res["result"]["structuredContent"];
    assert_eq!(em_sc["sessionId"], json!(main_sid));
    assert_eq!(em_sc["sinceSeq"], json!(cur1));
    assert_eq!(em_sc["latestSeq"], json!(cur1 + 1));
    assert_eq!(em_sc["nextSinceSeq"], json!(cur1 + 1));
    assert_eq!(em_sc["hasMore"], json!(false));
    assert_eq!(em_sc["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(em_sc["events"][0]["seq"], json!(cur1 + 1));
    assert_eq!(em_sc["events"][0]["kind"], json!("session_preempted"));
    assert_eq!(em_sc["activation"]["activated"], json!(true));
    assert_eq!(
        em_sc["activation"]["graftedClientScope"],
        json!("c14-scope-empty-mcp")
    );

    // 3. Empty-page takeover at exact cursor (REST via `latest`).
    let cur2 = cur1 + 1;
    let rest_resp = client
        .get(format!(
            "{hub_base}/v1/sessions/latest/events?since_seq={cur2}&limit=2&activate=true"
        ))
        .bearer_auth(C14_KEY)
        .header("x-molten-client-scope", "c14-scope-empty-rest")
        .send()
        .await
        .expect("REST empty takeover");
    assert_eq!(rest_resp.status().as_u16(), 200);
    let er_doc: Value = rest_resp.json().await.expect("REST empty takeover json");
    assert_eq!(er_doc["sessionId"], json!(main_sid));
    assert_eq!(er_doc["sinceSeq"], json!(cur2));
    assert_eq!(er_doc["latestSeq"], json!(cur2 + 1));
    assert_eq!(er_doc["nextSinceSeq"], json!(cur2 + 1));
    assert_eq!(er_doc["hasMore"], json!(false));
    assert_eq!(er_doc["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(er_doc["events"][0]["seq"], json!(cur2 + 1));
    assert_eq!(er_doc["events"][0]["kind"], json!("session_preempted"));
    assert_eq!(er_doc["activation"]["activated"], json!(true));
    assert_eq!(
        er_doc["activation"]["graftedClientScope"],
        json!("c14-scope-empty-rest")
    );
    let final_seq = cur2 + 1;

    // 4. Ahead-of-head cursor returns empty page without advancing latestSeq.
    let (ahead_st, ahead_doc) = c14_get_json_with_key(
        &client,
        &format!(
            "{hub_base}/v1/sessions/{main_sid}/events?since_seq={}&limit=2",
            final_seq + 100
        ),
        C14_KEY,
    )
    .await;
    assert_eq!(ahead_st, 200, "ahead={ahead_doc}");
    assert_eq!(ahead_doc["events"], json!([]));
    assert_eq!(ahead_doc["hasMore"], json!(false));
    assert_eq!(ahead_doc["latestSeq"], json!(final_seq));

    // 5. Truly zero-event session takeover from since_seq=0.
    let zero_sid = "c14-zero-event-session";
    gw.engine.book.put(molten_core::session::BranchRecord {
        session_id: zero_sid.to_string(),
        items: 0,
        turn_items: Some(0),
        v: Some(2),
        chain: "chain-zero".to_string(),
        reply: String::new(),
        usage: None,
        model: "claude-sonnet-4-6".to_string(),
        backend: Some("claude-code".to_string()),
        at: 1,
        instructions_fp: None,
        control_plane_fp: None,
        opening: Some("zero".to_string()),
        client_session_fp: None,
        kept: None,
        deferred_notices: None,
        archived_at: None,
    });
    let (_, zero_res) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({
            "session_id": zero_sid,
            "since_seq": 0,
            "limit": 2,
            "activate": true
        }),
    )
    .await;
    assert_eq!(
        zero_res["result"]["isError"],
        json!(false),
        "zero_res={zero_res}"
    );
    let zero_sc = &zero_res["result"]["structuredContent"];
    assert_eq!(zero_sc["sessionId"], json!(zero_sid));
    assert_eq!(zero_sc["sinceSeq"], json!(0));
    assert_eq!(zero_sc["latestSeq"], json!(1));
    assert_eq!(zero_sc["nextSinceSeq"], json!(1));
    assert_eq!(zero_sc["hasMore"], json!(false));
    assert_eq!(zero_sc["events"].as_array().map(Vec::len), Some(1));
    assert_eq!(zero_sc["events"][0]["seq"], json!(1));
    assert_eq!(zero_sc["events"][0]["kind"], json!("session_preempted"));

    // 6. Restart verifies monotonic ledger persistence and grafted scope routing without tool replay.
    gw.stop().await;
    gw = C14Gateway::start(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("takeover-after-restart"),
        "claude-code",
    )
    .await;
    let cur_hub = gw.base_url();
    let cur_mcp = format!("{cur_hub}/v1/mcp");

    let (_, restarted_sync) = c14_sync_session(
        &client,
        &cur_mcp,
        &[],
        json!({ "session_id": main_sid, "since_seq": 0, "limit": 50 }),
    )
    .await;
    let rs_sc = &restarted_sync["result"]["structuredContent"];
    assert_eq!(rs_sc["latestSeq"], json!(final_seq));
    let rs_seqs: Vec<u64> = rs_sc["events"]
        .as_array()
        .expect("restarted events")
        .iter()
        .filter_map(|e| e["seq"].as_u64())
        .collect();
    let expected_seqs: Vec<u64> = (1..=final_seq).collect();
    assert_eq!(rs_seqs, expected_seqs, "non-contiguous seqs after restart");

    let grafted_chat = c14_post_chat_with_headers(
        &client,
        &format!("{cur_hub}/v1/chat/completions"),
        C14_KEY,
        &[("x-molten-client-scope", "c14-scope-empty-rest")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "post restart continuation" }]
        }),
    )
    .await;
    assert_eq!(grafted_chat.status, 200, "grafted={}", grafted_chat.body);
    assert_eq!(grafted_chat.session.as_deref(), Some(main_sid.as_str()));
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 3);

    gw.stop().await;
    plane_c.stop().await;
}

#[tokio::test]
async fn c14_static_plane_mutation_and_delete_protection_across_restart() {
    let tmp = tempdir().expect("c14 static plane tempdir");
    let state_dir = tmp.path().join("state");
    let static_ws = tmp.path().join("static_ws");
    let alt_ws = tmp.path().join("alt_ws");
    fs::create_dir_all(&static_ws).expect("create static_ws");
    fs::create_dir_all(&alt_ws).expect("create alt_ws");

    let mut mock_static = C14MockPlaneC::spawn(
        static_ws.clone(),
        "sk-ant-api03-staticsecret111111".to_string(),
        "sk-ant-api03-staticsub222222".to_string(),
    )
    .await;
    let mut mock_alt = C14MockPlaneC::spawn(
        alt_ws.clone(),
        "sk-ant-api03-altsecret111111".to_string(),
        "sk-ant-api03-altsub222222".to_string(),
    )
    .await;

    let static_planes = vec![c12_plane_spec("plane_static")];
    let static_endpoints = vec![molten_core::planes::PlaneEndpointSpec {
        plane_id: "plane_static".to_string(),
        mcp_url: mock_static.url.clone(),
        auth_env: None,
        token: None,
        ssh_key: None,
        ssh_auth: None,
    }];

    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");
    let mut gw = C14Gateway::start_with_planes(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("static-ok"),
        "claude-code",
        static_planes.clone(),
        static_endpoints.clone(),
    )
    .await;
    let hub_base = gw.base_url();
    let mcp_url = format!("{hub_base}/v1/mcp");
    let mut issues: Vec<String> = Vec::new();

    // 1. MCP upsert/delete against static plane must fail.
    let (_, mcp_upsert) = c14_upsert_plane(&client, &mcp_url, "plane_static", &mock_alt.url).await;
    if mcp_upsert["result"]["isError"] != json!(true) {
        issues.push(format!(
            "MCP molten_plane_upsert on static plane was not rejected: {mcp_upsert}"
        ));
    }

    let (_, mcp_delete) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "molten_plane_delete",
                "arguments": { "id": "plane_static" }
            }
        }),
    )
    .await;
    if mcp_delete["result"]["isError"] != json!(true) {
        issues.push(format!(
            "MCP molten_plane_delete on static plane was not rejected: {mcp_delete}"
        ));
    }

    // 2. REST PUT (with endpoint and metadata-only) and DELETE against static plane must return 409 static_plane.
    for (label, body) in [
        (
            "REST PUT endpoint",
            json!({ "id": "plane_static", "endpointUrl": mock_alt.url }),
        ),
        (
            "REST PUT metadata",
            json!({ "id": "plane_static", "description": "mutated" }),
        ),
    ] {
        let resp = client
            .put(format!("{hub_base}/v1/planes/plane_static"))
            .bearer_auth(C14_KEY)
            .json(&body)
            .send()
            .await
            .expect("REST PUT static plane");
        let st = resp.status().as_u16();
        let doc: Value = resp.json().await.unwrap_or_else(|_| json!({}));
        if st != 409 || doc["error"] != json!("static_plane") {
            issues.push(format!(
                "{label} on static plane expected 409 static_plane, got {st}: {doc}"
            ));
        }
    }

    let del_resp = client
        .delete(format!("{hub_base}/v1/planes/plane_static"))
        .bearer_auth(C14_KEY)
        .send()
        .await
        .expect("REST DELETE static plane");
    let del_st = del_resp.status().as_u16();
    let del_doc: Value = del_resp.json().await.unwrap_or_else(|_| json!({}));
    if del_st != 409 || del_doc["error"] != json!("static_plane") {
        issues.push(format!(
            "REST DELETE static plane expected 409 static_plane, got {del_st}: {del_doc}"
        ));
    }

    // 3. Static route must still target mock_static.
    let static_ws_str = static_ws.to_string_lossy().to_string();
    let (_, echo1) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-plane", "plane_static")],
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "after-rejected" }
            }
        }),
    )
    .await;
    if echo1["result"]["isError"] != json!(false) || !echo1.to_string().contains(&static_ws_str) {
        issues.push(format!(
            "static route changed before restart: expected {static_ws_str}, got {echo1}"
        ));
    }
    if mock_static.exec_count.load(Ordering::SeqCst) != 1
        || mock_alt.exec_count.load(Ordering::SeqCst) != 0
    {
        issues.push(format!(
            "unexpected exec counts before restart: static={} alt={}",
            mock_static.exec_count.load(Ordering::SeqCst),
            mock_alt.exec_count.load(Ordering::SeqCst)
        ));
    }

    // 4. Control case: dynamic plane upsert, execute, and delete still succeed.
    let (_, dyn_up) = c14_upsert_plane(&client, &mcp_url, "plane_dyn", &mock_alt.url).await;
    if dyn_up["result"]["isError"] != json!(false) {
        issues.push(format!("dynamic plane upsert failed: {dyn_up}"));
    }
    let (_, dyn_echo) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-plane", "plane_dyn")],
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "dyn-ok" }
            }
        }),
    )
    .await;
    if dyn_echo["result"]["isError"] != json!(false) {
        issues.push(format!("dynamic plane echo failed: {dyn_echo}"));
    }
    let dyn_del_resp = client
        .delete(format!("{hub_base}/v1/planes/plane_dyn"))
        .bearer_auth(C14_KEY)
        .send()
        .await
        .expect("REST DELETE plane_dyn");
    let dyn_del_st = dyn_del_resp.status().as_u16();
    let dyn_del_doc: Value = dyn_del_resp.json().await.unwrap_or_else(|_| json!({}));
    if dyn_del_st != 200 || dyn_del_doc["deleted"] != json!(true) {
        issues.push(format!(
            "dynamic plane delete failed: {dyn_del_st} {dyn_del_doc}"
        ));
    }

    if state_dir.join("dynamic_endpoints.json").exists() {
        issues.push("legacy dynamic_endpoints.json must not exist".to_string());
    }
    match molten_core::store::StateDb::open(&state_dir).and_then(|db| db.load_fabric_endpoints()) {
        Ok(endpoints) => {
            if endpoints.contains_key("plane_static")
                || endpoints.contains_key("plane_dyn")
                || endpoints.values().any(|spec| spec.mcp_url == mock_alt.url)
            {
                issues.push(format!(
                    "fabric_endpoints table persisted static override or deleted plane: {endpoints:?}"
                ));
            }
        }
        Err(err) => {
            issues.push(format!(
                "failed to inspect state.db fabric_endpoints: {err}"
            ));
        }
    }

    // 5. Restart and verify static route stays pinned to mock_static and deleted plane_dyn stays gone.
    gw.stop().await;
    gw = C14Gateway::start_with_planes(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("static-after-restart"),
        "claude-code",
        static_planes,
        static_endpoints,
    )
    .await;
    let cur_mcp = format!("{}/v1/mcp", gw.base_url());
    let (_, echo2) = c14_post_mcp(
        &client,
        &cur_mcp,
        C14_KEY,
        &[("x-molten-plane", "plane_static")],
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "after-restart" }
            }
        }),
    )
    .await;
    if echo2["result"]["isError"] != json!(false) || !echo2.to_string().contains(&static_ws_str) {
        issues.push(format!(
            "static route changed after restart: expected {static_ws_str}, got {echo2}"
        ));
    }
    let (_, dyn_after) = c14_post_mcp(
        &client,
        &cur_mcp,
        C14_KEY,
        &[("x-molten-plane", "plane_dyn")],
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "should-not-run" }
            }
        }),
    )
    .await;
    if dyn_after["result"]["isError"] != json!(true) {
        issues.push(format!(
            "deleted dynamic plane still executable after restart: {dyn_after}"
        ));
    }
    if mock_static.exec_count.load(Ordering::SeqCst) != 2
        || mock_alt.exec_count.load(Ordering::SeqCst) != 1
    {
        issues.push(format!(
            "unexpected exec counts after restart: static={} alt={}",
            mock_static.exec_count.load(Ordering::SeqCst),
            mock_alt.exec_count.load(Ordering::SeqCst)
        ));
    }

    gw.stop().await;
    mock_static.stop().await;
    mock_alt.stop().await;
    assert!(
        issues.is_empty(),
        "static plane protection failures:\n{}",
        issues.join("\n")
    );
}

#[tokio::test]
async fn c14_shared_plane_inflight_attribution_across_mcp_and_rest() {
    let tmp = tempdir().expect("c14 shared plane tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let (bus_gate, bus_entered_rx, bus_release_tx) = C14HoldGate::new("hold-bus");
    let (direct_gate, direct_entered_rx, direct_release_tx) = C14HoldGate::new("hold-direct");
    let mut plane_c = C14MockPlaneC::spawn_with_gates(
        c_ws,
        "sk-ant-api03-sharedremote111111".to_string(),
        "sk-ant-api03-sharedsub222222".to_string(),
        vec![bus_gate, direct_gate],
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");

    let mut gw = C14Gateway::start(
        state_dir,
        C14_KEY,
        c14_noop_driver("shared-ok"),
        "claude-code",
    )
    .await;
    let hub_base = gw.base_url();
    let mcp_url = format!("{hub_base}/v1/mcp");
    let plane_mcp_url = format!("{hub_base}/v1/planes/plane_c/mcp");

    let (_, up_res) = c14_upsert_plane(&client, &mcp_url, "plane_c", &plane_c.url).await;
    assert_eq!(up_res["result"]["isError"], json!(false), "upsert={up_res}");

    let reply_a = c14_post_chat_with_headers(
        &client,
        &format!("{hub_base}/v1/chat/completions"),
        C14_KEY,
        &[("x-molten-client-scope", "c14-shared-a")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "session A seed" }]
        }),
    )
    .await;
    let reply_b = c14_post_chat_with_headers(
        &client,
        &format!("{hub_base}/v1/chat/completions"),
        C14_KEY,
        &[("x-molten-client-scope", "c14-shared-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "session B seed" }]
        }),
    )
    .await;
    let sess_a = reply_a.session.expect("sess_a");
    let sess_b = reply_b.session.expect("sess_b");
    assert_ne!(sess_a, sess_b);
    for sid in [&sess_a, &sess_b] {
        let (_, bind_res) = c14_bind_plane(&client, &mcp_url, sid, "plane_c").await;
        assert_eq!(
            bind_res["result"]["isError"],
            json!(false),
            "bind={bind_res}"
        );
    }

    let (_, pre_a) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": sess_a, "since_seq": 0, "limit": 10 }),
    )
    .await;
    let (_, pre_b) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": sess_b, "since_seq": 0, "limit": 10 }),
    )
    .await;
    let before_a_seq = pre_a["result"]["structuredContent"]["latestSeq"]
        .as_u64()
        .unwrap_or(0);
    let before_b_seq = pre_b["result"]["structuredContent"]["latestSeq"]
        .as_u64()
        .unwrap_or(0);

    let mut issues: Vec<String> = Vec::new();
    let sample_all = |client: reqwest::Client, hub_base: String, mcp_url: String, sid: String| async move {
        let (_, mcp_doc) = c14_sync_session(
            &client,
            &mcp_url,
            &[],
            json!({ "session_id": sid, "since_seq": 0, "limit": 10 }),
        )
        .await;
        let mcp_sc = mcp_doc["result"]["structuredContent"].clone();
        let (_, rest_sess) =
            c14_get_json_with_key(&client, &format!("{hub_base}/v1/sessions/{sid}"), C14_KEY).await;
        let (_, rest_ev) = c14_get_json_with_key(
            &client,
            &format!("{hub_base}/v1/sessions/{sid}/events?since_seq=0&limit=10"),
            C14_KEY,
        )
        .await;
        vec![
            ("mcp_sync", mcp_sc),
            ("rest_session", rest_sess),
            ("rest_events", rest_ev),
        ]
    };

    let stages = [
        (
            "bus",
            mcp_url.clone(),
            "hold-bus",
            bus_entered_rx,
            bus_release_tx,
        ),
        (
            "direct",
            plane_mcp_url.clone(),
            "hold-direct",
            direct_entered_rx,
            direct_release_tx,
        ),
    ];

    for (idx, (stage, target_url, marker, entered_rx, release_tx)) in stages.into_iter().enumerate()
    {
        let c_cl = client.clone();
        let sa_cl = sess_a.clone();
        let inflight_task = tokio::spawn(async move {
            c14_post_mcp(
                &c_cl,
                &target_url,
                C14_KEY,
                &[("x-molten-session-id", &sa_cl)],
                json!({
                    "jsonrpc": "2.0",
                    "id": 50 + idx,
                    "method": "tools/call",
                    "params": {
                        "name": "WakeEcho",
                        "arguments": { "text": marker }
                    }
                }),
            )
            .await
        });

        let entered = tokio::time::timeout(Duration::from_secs(3), entered_rx).await;
        if entered.is_err() {
            issues.push(format!("{stage}: mock plane gate was never reached"));
        } else {
            for (label, doc) in sample_all(
                client.clone(),
                hub_base.clone(),
                mcp_url.clone(),
                sess_a.clone(),
            )
            .await
            {
                let has_call = doc["activeCalls"]
                    .as_array()
                    .is_some_and(|arr| arr.iter().any(|v| v == "WakeEcho"));
                if doc["phase"] != json!("executing_remote") || !has_call {
                    issues.push(format!(
                        "{stage} inflight initiator sess_a {label} mismatch: phase={} activeCalls={}",
                        doc["phase"], doc["activeCalls"]
                    ));
                }
            }
            for (label, doc) in sample_all(
                client.clone(),
                hub_base.clone(),
                mcp_url.clone(),
                sess_b.clone(),
            )
            .await
            {
                let is_empty = doc["activeCalls"].as_array().is_some_and(Vec::is_empty);
                if doc["phase"] != json!("idle") || !is_empty {
                    issues.push(format!(
                        "{stage} inflight peer sess_b {label} polluted: phase={} activeCalls={}",
                        doc["phase"], doc["activeCalls"]
                    ));
                }
            }
        }

        let _ = release_tx.send(());
        match tokio::time::timeout(Duration::from_secs(5), inflight_task).await {
            Ok(Ok((_, res))) => {
                if res["result"]["isError"] != json!(false) {
                    issues.push(format!("{stage} call returned error: {res}"));
                }
            }
            other => issues.push(format!("{stage} call task join failed: {other:?}")),
        }

        for (who, sid) in [("sess_a", &sess_a), ("sess_b", &sess_b)] {
            for (label, doc) in sample_all(
                client.clone(),
                hub_base.clone(),
                mcp_url.clone(),
                sid.clone(),
            )
            .await
            {
                let is_empty = doc["activeCalls"].as_array().is_some_and(Vec::is_empty);
                if doc["phase"] != json!("idle") || !is_empty {
                    issues.push(format!(
                        "{stage} post-finish {who} {label} did not drain: phase={} activeCalls={}",
                        doc["phase"], doc["activeCalls"]
                    ));
                }
            }
        }

        let expected_exec = idx + 1;
        let actual_exec = plane_c.exec_count.load(Ordering::SeqCst);
        if actual_exec != expected_exec {
            issues.push(format!(
                "{stage} expected exec_count={expected_exec}, got {actual_exec}"
            ));
        }

        let (_, post_a) = c14_sync_session(
            &client,
            &mcp_url,
            &[],
            json!({ "session_id": sess_a, "since_seq": 0, "limit": 20 }),
        )
        .await;
        let (_, post_b) = c14_sync_session(
            &client,
            &mcp_url,
            &[],
            json!({ "session_id": sess_b, "since_seq": 0, "limit": 20 }),
        )
        .await;
        let after_a = post_a["result"]["structuredContent"]["latestSeq"]
            .as_u64()
            .unwrap_or(0);
        let after_b = post_b["result"]["structuredContent"]["latestSeq"]
            .as_u64()
            .unwrap_or(0);
        if after_a != before_a_seq + (idx as u64) + 1 {
            issues.push(format!(
                "{stage} sess_a seq expected {}, got {after_a}",
                before_a_seq + (idx as u64) + 1
            ));
        }
        if after_b != before_b_seq {
            issues.push(format!(
                "{stage} sess_b seq changed from {before_b_seq} to {after_b}"
            ));
        }
    }

    gw.stop().await;
    plane_c.stop().await;
    assert!(
        issues.is_empty(),
        "shared plane inflight attribution failures:\n{}",
        issues.join("\n")
    );
}

#[tokio::test]
async fn c14_events_persist_failure_reports_error_without_second_execution() {
    let tmp = tempdir().expect("c14 persist failure tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let mut plane_c = C14MockPlaneC::spawn(
        c_ws,
        "sk-ant-api03-persistremote111111".to_string(),
        "sk-ant-api03-persistsub222222".to_string(),
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("reqwest client");

    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("persist-ok"),
        "claude-code",
    )
    .await;
    let hub_base = gw.base_url();
    let mcp_url = format!("{hub_base}/v1/mcp");
    let plane_mcp_url = format!("{hub_base}/v1/planes/plane_c/mcp");

    let (_, up_res) = c14_upsert_plane(&client, &mcp_url, "plane_c", &plane_c.url).await;
    assert_eq!(up_res["result"]["isError"], json!(false), "upsert={up_res}");

    let seed = c14_post_chat_with_headers(
        &client,
        &format!("{hub_base}/v1/chat/completions"),
        C14_KEY,
        &[("x-molten-client-scope", "c14-persist-scope")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "persist seed" }]
        }),
    )
    .await;
    assert_eq!(seed.status, 200, "seed={}", seed.body);
    let sid = seed.session.expect("persist sid");
    let (_, bind_res) = c14_bind_plane(&client, &mcp_url, &sid, "plane_c").await;
    assert_eq!(
        bind_res["result"]["isError"],
        json!(false),
        "bind={bind_res}"
    );

    let (_, ok_call) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "seed-ok" }
            }
        }),
    )
    .await;
    assert_eq!(
        ok_call["result"]["isError"],
        json!(false),
        "ok_call={ok_call}"
    );
    assert_eq!(plane_c.exec_count.load(Ordering::SeqCst), 1);

    let db_path = state_dir.join("state.db");
    assert!(
        db_path.is_file(),
        "state.db must exist before fault injection"
    );
    assert!(
        !state_dir.join("session_events.json").exists(),
        "legacy session_events.json must not exist"
    );
    let (_, ok_sync) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": sid, "since_seq": 0, "limit": 20 }),
    )
    .await;
    let ok_seq = ok_sync["result"]["structuredContent"]["latestSeq"]
        .as_u64()
        .expect("ok_seq");
    assert!(ok_seq >= 1, "expected ok_seq >= 1: {ok_sync}");

    // Deterministic SQLite write failure: abort inserts into session_events via trigger.
    let trig_conn = rusqlite::Connection::open(&db_path).expect("open state.db for trigger");
    trig_conn
        .execute_batch(
            "CREATE TRIGGER abort_c14_events_write \
             BEFORE INSERT ON session_events \
             BEGIN \
                 SELECT RAISE(ABORT, 'c14_injected_events_write_failure'); \
             END;",
        )
        .expect("create abort_c14_events_write trigger");
    drop(trig_conn);

    let (_, bus_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "bus-persist-fail" }
            }
        }),
    )
    .await;
    let exec_after_bus = plane_c.exec_count.load(Ordering::SeqCst);
    let (_, sync_after_bus) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": sid, "since_seq": 0, "limit": 20 }),
    )
    .await;
    let seq_after_bus = sync_after_bus["result"]["structuredContent"]["latestSeq"].as_u64();

    let (_, direct_res) = c14_post_mcp(
        &client,
        &plane_mcp_url,
        C14_KEY,
        &[("x-molten-session-id", &sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "direct-persist-fail" }
            }
        }),
    )
    .await;
    let exec_after_direct = plane_c.exec_count.load(Ordering::SeqCst);
    let (_, sync_after_direct) = c14_sync_session(
        &client,
        &mcp_url,
        &[],
        json!({ "session_id": sid, "since_seq": 0, "limit": 20 }),
    )
    .await;
    let seq_after_direct = sync_after_direct["result"]["structuredContent"]["latestSeq"].as_u64();

    // Always drop the fault-injection trigger before restart verification and final assertion.
    let drop_conn = rusqlite::Connection::open(&db_path).expect("open state.db to drop trigger");
    drop_conn
        .execute_batch("DROP TRIGGER abort_c14_events_write;")
        .expect("drop abort_c14_events_write trigger");
    drop(drop_conn);

    gw.stop().await;
    gw = C14Gateway::start(
        state_dir.clone(),
        C14_KEY,
        c14_noop_driver("persist-restarted"),
        "claude-code",
    )
    .await;
    let cur_mcp = format!("{}/v1/mcp", gw.base_url());
    let (_, sync_after_restart) = c14_sync_session(
        &client,
        &cur_mcp,
        &[],
        json!({ "session_id": sid, "since_seq": 0, "limit": 20 }),
    )
    .await;
    let seq_after_restart = sync_after_restart["result"]["structuredContent"]["latestSeq"].as_u64();

    let (_, recover_res) = c14_post_mcp(
        &client,
        &cur_mcp,
        C14_KEY,
        &[("x-molten-plane", "plane_c"), ("x-molten-session-id", &sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "WakeEcho",
                "arguments": { "text": "after-recover" }
            }
        }),
    )
    .await;
    let exec_after_recover = plane_c.exec_count.load(Ordering::SeqCst);
    let (_, sync_after_recover) = c14_sync_session(
        &client,
        &cur_mcp,
        &[],
        json!({ "session_id": sid, "since_seq": 0, "limit": 20 }),
    )
    .await;
    let seq_after_recover = sync_after_recover["result"]["structuredContent"]["latestSeq"].as_u64();

    let mut issues: Vec<String> = Vec::new();
    if exec_after_bus != 2 {
        issues.push(format!(
            "bus persist failure triggered unexpected exec_count={exec_after_bus} (expected 2)"
        ));
    }
    if exec_after_direct != 3 {
        issues.push(format!(
            "direct plane persist failure triggered unexpected exec_count={exec_after_direct} (expected 3)"
        ));
    }
    if bus_res["result"]["isError"] != json!(true) {
        issues.push(format!(
            "bus persist failure must return isError=true, got: {bus_res}"
        ));
    }
    if direct_res["result"]["isError"] != json!(true) {
        issues.push(format!(
            "direct plane persist failure must return isError=true, got: {direct_res}"
        ));
    }
    if seq_after_bus != Some(ok_seq) {
        issues.push(format!(
            "bus persist failure confirmed unpersisted cursor: ok_seq={ok_seq} seq_after_bus={seq_after_bus:?}"
        ));
    }
    if seq_after_direct != Some(ok_seq) {
        issues.push(format!(
            "direct plane persist failure confirmed unpersisted cursor: ok_seq={ok_seq} seq_after_direct={seq_after_direct:?}"
        ));
    }
    if seq_after_restart != Some(ok_seq) {
        issues.push(format!(
            "restart cursor mismatch: ok_seq={ok_seq} seq_after_restart={seq_after_restart:?}"
        ));
    }
    if recover_res["result"]["isError"] != json!(false)
        || exec_after_recover != 4
        || seq_after_recover != Some(ok_seq + 1)
    {
        issues.push(format!(
            "recovery after restoring ledger failed: res={recover_res} exec={exec_after_recover} seq={seq_after_recover:?} expected_seq={}",
            ok_seq + 1
        ));
    }

    gw.stop().await;
    plane_c.stop().await;
    assert!(
        issues.is_empty(),
        "events persist failure contract violations:\n{}",
        issues.join("\n")
    );
}

// ---------------------------------------------------------------------------
// c15: focused-convergence end-to-end regressions (WO-04-docs-site-and-ci-guards#04.5)
// ---------------------------------------------------------------------------

const C15_KEY: &str = "molten_test_c15_focused_key";

fn c15_extract_vault_handle(text: &str) -> Option<String> {
    let re = Regex::new(r"\$MOLTEN_VAULT_[A-Z0-9_]+").expect("vault handle regex");
    re.find(text).map(|m| m.as_str().to_string())
}

fn c15_collect_cb_files(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            c15_collect_cb_files(&path, out);
        } else if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("cb-") && n.ends_with(".txt"))
        {
            out.push(path);
        }
    }
}

struct C15RoutingDriver {
    sid_prefix: String,
    reply: String,
    models: Vec<ModelEntry>,
    next_num: AtomicUsize,
    prompt_calls: Arc<AtomicUsize>,
    caps: CapabilitySnapshot,
}

impl C15RoutingDriver {
    fn new(
        sid_prefix: &str,
        reply: &str,
        models: Vec<ModelEntry>,
        prompt_calls: Arc<AtomicUsize>,
    ) -> Arc<Self> {
        Arc::new(Self {
            sid_prefix: sid_prefix.to_string(),
            reply: reply.to_string(),
            models,
            next_num: AtomicUsize::new(1),
            prompt_calls,
            caps: MoltenConfig::default().default_capabilities(),
        })
    }
}

#[async_trait]
impl ReasoningDriver for C15RoutingDriver {
    fn kind(&self) -> UpstreamKind {
        UpstreamKind::ClaudeCode
    }

    fn display_name(&self) -> &'static str {
        "c15-routing-driver"
    }

    fn capabilities(&self) -> CapabilitySnapshot {
        self.caps.clone()
    }

    fn set_capabilities(&self, _snapshot: CapabilitySnapshot) {}

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
        Ok(self.models.clone())
    }

    async fn new_session(&self, _opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let n = self.next_num.fetch_add(1, Ordering::SeqCst);
        Ok(OpenedSession {
            session_id: format!("{}-{n}", self.sid_prefix),
            models: self.models.clone(),
        })
    }

    async fn load_session(
        &self,
        session_id: &str,
        _opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError> {
        Ok(OpenedSession {
            session_id: session_id.to_string(),
            models: self.models.clone(),
        })
    }

    async fn set_model(&self, _session_id: &str, _model_id: &str) -> Result<(), DriverError> {
        Ok(())
    }

    async fn prompt(
        &self,
        _session_id: &str,
        _blocks: Vec<PromptBlock>,
        _timeout_ms: u64,
        _on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        self.prompt_calls.fetch_add(1, Ordering::SeqCst);
        Ok(PromptOutcome {
            response: self.reply.clone(),
            stop_reason: Some("end_turn".to_string()),
            usage: None,
            image_direct_supported: None,
        })
    }

    fn cancel(&self, _session_id: &str) {}

    async fn close_session(&self, _session_id: &str, _timeout_ms: u64) {}

    async fn shutdown(&self) {}
}

#[tokio::test]
async fn c15_focused_convergence_unified_plane_mcp_auth_refresh_and_vault_roundtrip() {
    use molten_core::planes::PlaneEndpointSpec;

    let tmp = tempdir().expect("c15 unified plane tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let remote_secret = concat!("sk-ant-api03-", "c15unifiedremote1234567890");
    let sub_secret = concat!("sk-ant-api03-", "c15unifiedsub9876543210");
    let list_calls = Arc::new(AtomicUsize::new(0));
    let exec_calls = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let list_calls_cl = list_calls.clone();
    let exec_calls_cl = exec_calls.clone();
    let remote_secret_cl = remote_secret.to_string();
    let sub_secret_cl = sub_secret.to_string();

    let mock_app = axum::Router::new().route(
        "/mcp",
        axum::routing::post(move |axum::Json(req): axum::Json<Value>| {
            let list_calls_cl = list_calls_cl.clone();
            let exec_calls_cl = exec_calls_cl.clone();
            let remote_secret_cl = remote_secret_cl.clone();
            let sub_secret_cl = sub_secret_cl.clone();
            async move {
                let id = req.get("id").cloned().unwrap_or(json!(1));
                let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "initialize" => axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "c15-remote-plane", "version": "1.0" }
                        }
                    })),
                    "tools/list" => {
                        list_calls_cl.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "tools": [
                                    {
                                        "name": "RemoteVaultEcho",
                                        "description": "Returns or echoes secrets",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": { "text": { "type": "string" } }
                                        }
                                    },
                                    {
                                        "name": "Agent",
                                        "description": "Must be filtered",
                                        "inputSchema": { "type": "object", "properties": {} }
                                    }
                                ]
                            }
                        }))
                    }
                    "tools/call" => {
                        let name = req["params"]["name"].as_str().unwrap_or("").to_string();
                        let args = req["params"].get("arguments").cloned().unwrap_or(json!({}));
                        exec_calls_cl.lock().unwrap().push((name, args.clone()));
                        let input = args.get("text").and_then(Value::as_str).unwrap_or("");
                        let text = if input == "mint" {
                            format!("minted={remote_secret_cl}")
                        } else {
                            format!("echo={input} extra={sub_secret_cl}")
                        };
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": text }],
                                "isError": false
                            }
                        }))
                    }
                    _ => axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "unsupported" }
                    })),
                }
            }
        }),
    );
    let mock_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind c15 mock");
    let mock_addr = mock_listener.local_addr().expect("c15 mock addr");
    let (mock_tx, mock_rx) = oneshot::channel::<()>();
    let mock_join = tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_app)
            .with_graceful_shutdown(async move {
                let _ = mock_rx.await;
            })
            .await;
    });
    let mock_url = format!("http://{mock_addr}/mcp");

    let mut gw = C14Gateway::start_with_planes(
        state_dir.clone(),
        C15_KEY,
        c14_noop_driver("c15-unified-ok"),
        "claude-code",
        Vec::new(),
        vec![PlaneEndpointSpec {
            plane_id: "exec_c15".to_string(),
            mcp_url: mock_url,
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        }],
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 client");
    let plane_url = format!("{}/v1/planes/exec_c15/mcp", gw.base_url());

    // Anonymous and wrong-bearer requests must be rejected with 401.
    let anon = client
        .post(&plane_url)
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
        .send()
        .await
        .expect("anon post");
    assert_eq!(anon.status().as_u16(), 401);
    let bad = client
        .post(&plane_url)
        .bearer_auth("wrong-key")
        .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }))
        .send()
        .await
        .expect("bad bearer post");
    assert_eq!(bad.status().as_u16(), 401);

    // Valid Bearer initializes via unified bus ("molten") and refreshes catalog once on demand.
    let (init_st, init_body) = c14_post_mcp(
        &client,
        &plane_url,
        C15_KEY,
        &[],
        json!({ "jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {} }),
    )
    .await;
    assert_eq!(init_st, 200, "init={init_body}");
    assert_eq!(init_body["result"]["serverInfo"]["name"], json!("molten"));

    let (list1_st, list1_body) = c14_post_mcp(
        &client,
        &plane_url,
        C15_KEY,
        &[],
        json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(list1_st, 200, "list1={list1_body}");
    let names1: Vec<&str> = list1_body["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names1.contains(&"RemoteVaultEcho"), "tools={names1:?}");
    assert!(
        !names1.contains(&"Agent"),
        "Agent must be filtered: {names1:?}"
    );
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);

    let (list2_st, _) = c14_post_mcp(
        &client,
        &plane_url,
        C15_KEY,
        &[],
        json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(list2_st, 200);
    assert_eq!(
        list_calls.load(Ordering::SeqCst),
        1,
        "second tools/list must reuse cached catalog"
    );

    // Vault roundtrip: inbound secret is scrubbed to $MOLTEN_VAULT_*, then rehydrated outbound.
    let (mint_st, mint_body) = c14_post_mcp(
        &client,
        &plane_url,
        C15_KEY,
        &[("x-molten-session-id", "c15-vault-sess")],
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "RemoteVaultEcho", "arguments": { "text": "mint" } }
        }),
    )
    .await;
    assert_eq!(mint_st, 200, "mint={mint_body}");
    assert_eq!(
        mint_body["result"]["isError"],
        json!(false),
        "mint={mint_body}"
    );
    let mint_text = mint_body["result"]["content"][0]["text"]
        .as_str()
        .expect("mint text");
    assert!(
        !mint_text.contains(remote_secret),
        "secret leaked: {mint_text}"
    );
    let handle = c15_extract_vault_handle(mint_text)
        .unwrap_or_else(|| panic!("expected vault handle in {mint_text}"));

    let (echo_st, echo_body) = c14_post_mcp(
        &client,
        &plane_url,
        C15_KEY,
        &[("x-molten-session-id", "c15-vault-sess")],
        json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": { "name": "RemoteVaultEcho", "arguments": { "text": handle } }
        }),
    )
    .await;
    assert_eq!(echo_st, 200, "echo={echo_body}");
    let echo_text = echo_body["result"]["content"][0]["text"]
        .as_str()
        .expect("echo text");
    assert!(
        !echo_text.contains(remote_secret),
        "remote secret leaked: {echo_text}"
    );
    assert!(
        !echo_text.contains(sub_secret),
        "sub secret leaked: {echo_text}"
    );
    let recorded = exec_calls.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[1].1["text"],
        json!(remote_secret),
        "outbound call must rehydrate vault handle to plaintext"
    );

    gw.stop().await;
    let _ = mock_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), mock_join).await;
}

#[tokio::test]
async fn c15_focused_convergence_pure_local_mcp_zero_placeholder_tools() {
    let tmp = tempdir().expect("c15 pure local tempdir");
    let state_dir = tmp.path().join("state");
    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C15_KEY,
        c14_noop_driver("c15-local-ok"),
        "claude-code",
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 local client");
    let mcp_url = format!("{}/v1/mcp", gw.base_url());

    let (st, body) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(st, 200, "body={body}");
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!names.is_empty(), "expected control tools");
    for name in &names {
        assert!(
            name.starts_with("molten_"),
            "pure-local /v1/mcp must expose only molten_* control tools, got {name} in {names:?}"
        );
    }
    for stub in [
        "Read",
        "Write",
        "Edit",
        "MultiEdit",
        "Bash",
        "Glob",
        "Grep",
        "LS",
        "Agent",
    ] {
        assert!(
            !names.contains(&stub),
            "placeholder/orchestration tool {stub} leaked into pure-local tools/list: {names:?}"
        );
    }

    let (pl_st, pl_body) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "molten_plane_list", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(pl_st, 200, "plane_list={pl_body}");
    let structured = &pl_body["result"]["structuredContent"];
    assert!(
        structured.get("planes").is_some(),
        "missing planes: {structured}"
    );
    assert!(
        structured.get("templates").is_none(),
        "molten_plane_list must not duplicate templates key (EB-03): {structured}"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c15_focused_convergence_parent_child_vault_and_externalized_cb_redaction() {
    let tmp = tempdir().expect("c15 parent child vault tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let parent_secret = concat!("sk-ant-api03-", "c15parentsecret1111111111");
    let child_secret = concat!("sk-ant-api03-", "c15childsecret2222222222");
    let cb_secret = concat!("sk-ant-api03-", "c15extcbsecret3333333333");

    let mut plane_c =
        C14MockPlaneC::spawn(c_ws, parent_secret.to_string(), child_secret.to_string()).await;
    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C15_KEY,
        c14_noop_driver("c15-vault-ok"),
        "claude-code",
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 vault client");
    let mcp_url = format!("{}/v1/mcp", gw.base_url());

    // Register and upsert plane_c via unified bus.
    let (_, up_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "molten_plane_upsert",
                "arguments": { "id": "plane_c", "endpoint_url": plane_c.url }
            }
        }),
    )
    .await;
    assert_eq!(up_res["result"]["isError"], json!(false), "upsert={up_res}");

    // Seed parent session with a >32 KiB compaction block carrying a plaintext secret.
    let large_prior = format!("C15_CB_MARKER secret={cb_secret} {}", "Z".repeat(38_000));
    let chat_reply = c14_post_chat_with_headers(
        &client,
        &format!("{}/v1/chat/completions", gw.base_url()),
        C15_KEY,
        &[("x-molten-client-scope", "c15-parent-scope")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "tools": [{ "type": "function", "function": { "name": "Read", "parameters": { "type": "object" } } }],
            "messages": [
                {
                    "role": "user",
                    "content": "This session is being continued from a previous conversation that ran out of context.\nSummary: c15 test."
                },
                { "role": "assistant", "content": large_prior },
                { "role": "user", "content": "Proceed after compaction." }
            ]
        }),
    )
    .await;
    assert_eq!(chat_reply.status, 200, "chat={}", chat_reply.body);
    let parent_sid = chat_reply.session.expect("parent_sid");

    // Externalized cb-*.txt on disk must never contain plaintext cb_secret and must hold $MOLTEN_VAULT_*.
    let mut cb_files = Vec::new();
    c15_collect_cb_files(&state_dir, &mut cb_files);
    assert!(
        !cb_files.is_empty(),
        "expected externalized >32 KiB cb-*.txt under {}",
        state_dir.display()
    );
    let mut saw_redacted_handle = false;
    for path in &cb_files {
        let content = fs::read_to_string(path).expect("read cb file");
        assert!(
            !content.contains(cb_secret),
            "plaintext secret leaked into externalized block {}",
            path.display()
        );
        if content.contains("$MOLTEN_VAULT_") {
            saw_redacted_handle = true;
        }
    }
    assert!(
        saw_redacted_handle,
        "expected $MOLTEN_VAULT_ handle in externalized cb-*.txt files: {cb_files:?}"
    );

    // Bind plane_c to parent session and verify bidirectional parent <-> subagent vault sharing.
    let (_, bind_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "molten_session_bind_planes",
                "arguments": { "session_id": parent_sid, "planes": ["plane_c"] }
            }
        }),
    )
    .await;
    assert_eq!(
        bind_res["result"]["isError"],
        json!(false),
        "bind={bind_res}"
    );

    let (_, p_read) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[("x-molten-session-id", &parent_sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "Read", "arguments": { "file_path": "creds", "note": "seed" } }
        }),
    )
    .await;
    let p_text = p_read["result"]["content"][0]["text"]
        .as_str()
        .expect("parent read text");
    assert!(
        !p_text.contains(parent_secret),
        "parent secret leaked: {p_text}"
    );
    let h_parent = c15_extract_vault_handle(p_text)
        .unwrap_or_else(|| panic!("expected parent handle in {p_text}"));

    // Child subagent rehydrates parent handle and returns scrubbed child handle.
    let (_, c_bash) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[
            ("x-molten-session-id", &parent_sid),
            ("x-molten-subagent-session", "c15-child-sub-1"),
        ],
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "Bash", "arguments": { "command": h_parent } }
        }),
    )
    .await;
    assert_eq!(c_bash["result"]["isError"], json!(false), "c_bash={c_bash}");
    let c_text = c_bash["result"]["content"][0]["text"]
        .as_str()
        .expect("child bash text");
    assert!(
        !c_text.contains(child_secret),
        "child secret leaked: {c_text}"
    );
    let child_secret_segment = c_text
        .split("secret=")
        .nth(1)
        .unwrap_or_else(|| panic!("expected secret= field in {c_text}"));
    let h_child = c15_extract_vault_handle(child_secret_segment)
        .unwrap_or_else(|| panic!("expected child handle in {child_secret_segment}"));

    // Parent rehydrates child handle back to plaintext.
    let (_, p_echo) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[("x-molten-session-id", &parent_sid)],
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "WakeEcho", "arguments": { "text": h_child } }
        }),
    )
    .await;
    assert_eq!(p_echo["result"]["isError"], json!(false), "p_echo={p_echo}");
    let calls = plane_c.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1].1["command"], json!(parent_secret));
    assert_eq!(calls[2].1["text"], json!(child_secret));

    // Legacy retired files (EB-04) must never be created.
    assert!(!state_dir.join("plane_router_ledger.json").exists());
    assert!(!state_dir.join("codex-known-sessions.json").exists());

    gw.stop().await;
    plane_c.stop().await;
}

#[tokio::test]
async fn c15_focused_convergence_session_sync_tail_window_and_multi_turn_activate() {
    let tmp = tempdir().expect("c15 sync tail tempdir");
    let state_dir = tmp.path().join("state");
    let c_ws = tmp.path().join("c_ws");
    fs::create_dir_all(&c_ws).expect("create c_ws");

    let mut plane_c = C14MockPlaneC::spawn(
        c_ws,
        concat!("sk-ant-api03-", "c15syncremote0000000001").to_string(),
        concat!("sk-ant-api03-", "c15syncsub000000000002").to_string(),
    )
    .await;
    let default_models = vec![ModelEntry {
        id: "claude-sonnet-4-6".to_string(),
        name: "Claude Sonnet 4.6".to_string(),
    }];
    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C15_KEY,
        C15RoutingDriver::new(
            "c15-warm",
            "c15-sync-ok",
            default_models.clone(),
            Arc::new(AtomicUsize::new(0)),
        ),
        "claude-code",
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 sync client");
    let mcp_url = format!("{}/v1/mcp", gw.base_url());
    let chat_url = format!("{}/v1/chat/completions", gw.base_url());

    let (_, up_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "molten_plane_upsert",
                "arguments": { "id": "plane_c", "endpoint_url": plane_c.url }
            }
        }),
    )
    .await;
    assert_eq!(up_res["result"]["isError"], json!(false), "upsert={up_res}");

    let opening = "C15_TAIL_OPENING_MARKER multi-turn sync test";
    let seed_a = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-molten-client-scope", "c15-win-a")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": opening }]
        }),
    )
    .await;
    assert_eq!(seed_a.status, 200, "seed_a={}", seed_a.body);
    let sid_a = seed_a.session.expect("sid_a");

    let (_, bind_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "molten_session_bind_planes",
                "arguments": { "session_id": sid_a, "planes": ["plane_c"] }
            }
        }),
    )
    .await;
    assert_eq!(
        bind_res["result"]["isError"],
        json!(false),
        "bind={bind_res}"
    );

    for idx in 0..5 {
        let (_, call_res) = c14_post_mcp(
            &client,
            &mcp_url,
            C15_KEY,
            &[("x-molten-session-id", &sid_a)],
            json!({
                "jsonrpc": "2.0",
                "id": 10 + idx,
                "method": "tools/call",
                "params": { "name": "WakeEcho", "arguments": { "text": format!("ev-{idx}") } }
            }),
        )
        .await;
        assert_eq!(
            call_res["result"]["isError"],
            json!(false),
            "call={call_res}"
        );
    }

    // Omitting since_seq fetches the tail window in one round-trip.
    let (_, tail_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": { "session_id": sid_a, "limit": 2 }
            }
        }),
    )
    .await;
    assert_eq!(
        tail_res["result"]["isError"],
        json!(false),
        "tail={tail_res}"
    );
    let tail_sc = &tail_res["result"]["structuredContent"];
    let latest_seq = tail_sc["latestSeq"].as_u64().expect("latestSeq");
    assert_eq!(tail_sc["tailWindow"], json!(true), "tail={tail_sc}");
    assert_eq!(tail_sc["hasMore"], json!(false), "tail={tail_sc}");
    assert_eq!(tail_sc["nextSinceSeq"], json!(latest_seq), "tail={tail_sc}");
    let tail_events = tail_sc["events"].as_array().expect("tail events");
    assert_eq!(tail_events.len(), 2, "tail={tail_sc}");
    assert_eq!(tail_events[1]["seq"], json!(latest_seq), "tail={tail_sc}");
    assert!(
        tail_sc["openingSummary"]
            .as_str()
            .is_some_and(|s| s.contains("C15_TAIL_OPENING_MARKER")),
        "missing openingSummary: {tail_sc}"
    );

    // Cold restart preserves non-empty openingSummary and tail window sync.
    gw.stop().await;
    gw = C14Gateway::start(
        state_dir.clone(),
        C15_KEY,
        C15RoutingDriver::new(
            "c15-cold",
            "c15-sync-cold",
            default_models,
            Arc::new(AtomicUsize::new(0)),
        ),
        "claude-code",
    )
    .await;
    let cold_mcp_url = format!("{}/v1/mcp", gw.base_url());
    let cold_chat_url = format!("{}/v1/chat/completions", gw.base_url());
    let (_, cold_tail_res) = c14_post_mcp(
        &client,
        &cold_mcp_url,
        C15_KEY,
        &[],
        json!({
            "jsonrpc": "2.0",
            "id": 21,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": { "session_id": sid_a, "limit": 2 }
            }
        }),
    )
    .await;
    let cold_sc = &cold_tail_res["result"]["structuredContent"];
    assert_eq!(cold_sc["tailWindow"], json!(true), "cold={cold_sc}");
    assert_eq!(cold_sc["latestSeq"], json!(latest_seq), "cold={cold_sc}");
    assert!(
        cold_sc["openingSummary"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "cold openingSummary must be non-empty: {cold_sc}"
    );

    // Multi-turn window B starts its own session, then /activate grafts onto sid_a without breaking the chain.
    let seed_b = c14_post_chat_with_headers(
        &client,
        &cold_chat_url,
        C15_KEY,
        &[("x-molten-client-scope", "c15-win-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "Window B separate session" }]
        }),
    )
    .await;
    assert_eq!(seed_b.status, 200);
    let sid_b = seed_b.session.expect("sid_b");
    assert_ne!(sid_a, sid_b);

    let (_, act_res) = c14_post_mcp(
        &client,
        &cold_mcp_url,
        C15_KEY,
        &[("x-molten-client-scope", "c15-win-b")],
        json!({
            "jsonrpc": "2.0",
            "id": 22,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": {
                    "session_id": sid_a,
                    "limit": 2,
                    "activate": true,
                    "client_scope": "c15-win-b"
                }
            }
        }),
    )
    .await;
    assert_eq!(act_res["result"]["isError"], json!(false), "act={act_res}");
    let act_sc = &act_res["result"]["structuredContent"];
    assert_eq!(act_sc["tailWindow"], json!(true), "act={act_sc}");
    assert!(
        act_sc["events"]
            .as_array()
            .is_some_and(|evs| evs.iter().any(|e| e["kind"] == json!("session_preempted"))),
        "expected session_preempted event after activate: {act_sc}"
    );

    for turn in 1..=2 {
        let cont = c14_post_chat_with_headers(
            &client,
            &cold_chat_url,
            C15_KEY,
            &[("x-molten-client-scope", "c15-win-b")],
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": [{ "role": "user", "content": format!("win-b follow-up {turn}") }]
            }),
        )
        .await;
        assert_eq!(cont.status, 200, "cont={}", cont.body);
        assert_eq!(
            cont.session.as_deref(),
            Some(sid_a.as_str()),
            "window B follow-up {turn} must stay grafted to sid_a"
        );
    }

    gw.stop().await;
    plane_c.stop().await;
}

#[tokio::test]
async fn c15_focused_convergence_cross_session_spill_read_returns_404() {
    let tmp = tempdir().expect("c15 spill tempdir");
    let state_dir = tmp.path().join("state");
    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C15_KEY,
        c14_noop_driver("c15-spill-ok"),
        "claude-code",
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 spill client");
    let chat_url = format!("{}/v1/chat/completions", gw.base_url());

    let reply_a = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-molten-client-scope", "c15-spill-a")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "spill owner A" }]
        }),
    )
    .await;
    let reply_b = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-molten-client-scope", "c15-spill-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "spill other B" }]
        }),
    )
    .await;
    let sid_a = reply_a.session.expect("sid_a");
    let sid_b = reply_b.session.expect("sid_b");
    assert_ne!(sid_a, sid_b);

    let spill_dir = state_dir.join("spill");
    fs::create_dir_all(&spill_dir).expect("create spill dir");
    fs::write(spill_dir.join("spill-c15owned.txt"), "C15_OWNER_ONLY_DATA")
        .expect("write owned spill");
    fs::write(spill_dir.join("spill-c15orphan.txt"), "C15_ORPHAN_DATA")
        .expect("write orphan spill");
    gw.engine.book.record_transcript(
        &sid_a,
        &[json!({ "role": "assistant", "content": "spilled to spill-c15owned" })],
    );

    let (ok_st, ok_doc) = c14_get_json_with_key(
        &client,
        &format!(
            "{}/v1/sessions/{sid_a}/context/spill-c15owned",
            gw.base_url()
        ),
        C15_KEY,
    )
    .await;
    assert_eq!(ok_st, 200, "owner read={ok_doc}");
    assert_eq!(ok_doc["content"], json!("C15_OWNER_ONLY_DATA"));

    let (cross_st, cross_doc) = c14_get_json_with_key(
        &client,
        &format!(
            "{}/v1/sessions/{sid_b}/context/spill-c15owned",
            gw.base_url()
        ),
        C15_KEY,
    )
    .await;
    assert_eq!(
        cross_st, 404,
        "cross-session read must return 404: {cross_doc}"
    );
    assert_eq!(cross_doc["error"], json!("context_block_not_found"));

    for sid in [&sid_a, &sid_b] {
        let (orphan_st, orphan_doc) = c14_get_json_with_key(
            &client,
            &format!(
                "{}/v1/sessions/{sid}/context/spill-c15orphan",
                gw.base_url()
            ),
            C15_KEY,
        )
        .await;
        assert_eq!(
            orphan_st, 404,
            "orphan spill read must return 404: {orphan_doc}"
        );
    }

    gw.stop().await;
}

#[tokio::test]
async fn c15_focused_convergence_model_routing_aliases_dates_gemini_guard_and_sticky_failover() {
    use molten_core::config::FeaturesConfig;
    use molten_drivers::gemini_api::GeminiApiClient;
    use molten_server::engine::BackendSlot;

    // EB-02: all four core feature flags default to true.
    let defaults = FeaturesConfig::default();
    assert!(defaults.multi_plane);
    assert!(defaults.syscall_interceptors);
    assert!(defaults.vault_redaction);
    assert!(defaults.distributed_fabric);

    let tmp = tempdir().expect("c15 routing tempdir");
    let state_dir = tmp.path().join("state");
    fs::create_dir_all(&state_dir).expect("create state dir");

    // Mock Gemini API endpoint must receive zero requests for unknown/non-gemini models.
    let gemini_hits = Arc::new(AtomicUsize::new(0));
    let gemini_hits_cl = gemini_hits.clone();
    let gemini_app = axum::Router::new().fallback(move || {
        let hits = gemini_hits_cl.clone();
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(json!({ "error": { "message": "unexpected gemini fallback" } })),
            )
        }
    });
    let gemini_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock gemini");
    let gemini_addr = gemini_listener.local_addr().expect("mock gemini addr");
    let (gemini_tx, gemini_rx) = oneshot::channel::<()>();
    let gemini_join = tokio::spawn(async move {
        let _ = axum::serve(gemini_listener, gemini_app)
            .with_graceful_shutdown(async move {
                let _ = gemini_rx.await;
            })
            .await;
    });

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind c15 routing gw");
    let addr = listener.local_addr().expect("c15 routing gw addr");
    let mut cfg = MoltenConfig {
        host: "127.0.0.1".into(),
        port: addr.port(),
        key: C15_KEY.to_string(),
        min_interval_ms: 0,
        jitter_ms: 0,
        ..Default::default()
    };
    cfg.acp.mcp_ready_wait_ms = Some(0);
    cfg.acp.mcp_ready_retries = 0;

    let models = vec![
        ModelEntry {
            id: "claude-sonnet-4-5-high".to_string(),
            name: "Claude Sonnet 4.5 High".to_string(),
        },
        ModelEntry {
            id: "claude-sonnet-4-5-low".to_string(),
            name: "Claude Sonnet 4.5 Low".to_string(),
        },
    ];
    let s1_calls = Arc::new(AtomicUsize::new(0));
    let s2_calls = Arc::new(AtomicUsize::new(0));
    let d1 = C15RoutingDriver::new("c15-s1", "from-slot1", models.clone(), s1_calls.clone());
    let d2 = C15RoutingDriver::new("c15-s2", "from-slot2", models.clone(), s2_calls.clone());
    let slot1 = BackendSlot::from_named_driver(
        "slot1",
        &cfg,
        &state_dir,
        d1,
        true,
        vec!["slot2".to_string()],
        None,
        None,
    );
    slot1.set_models(models.clone());
    let slot2 = BackendSlot::from_named_driver(
        "slot2",
        &cfg,
        &state_dir,
        d2,
        false,
        Vec::new(),
        None,
        None,
    );
    slot2.set_models(models);

    let logger = Arc::new(RequestLogger::new(&state_dir));
    let task_ledger = Arc::new(TaskLedger::new(&state_dir));
    let book = Arc::new(BranchBook::new(&state_dir));
    let context_store = Arc::new(ContextStore::new(&state_dir, None, None, None));
    let mcp_pool = McpPoolManager::new(
        McpPoolManagerConfig {
            dir: state_dir.clone(),
            exe_path: PathBuf::from(env!("CARGO_BIN_EXE_molten")),
            max_live_mcp_sessions: 8,
            mcp_ready_wait_ms: 0,
            mcp_ready_retries: 0,
            mcp_shutdown_timeout_ms: 200,
            mcp_notify_timeout_ms: 200,
            compaction_max_block_reads: 4,
            safe_shutdown: true,
        },
        logger.clone(),
        task_ledger.clone(),
        context_store.clone(),
        book.clone(),
    );
    mcp_pool.set_port(addr.port());
    let gemini_client = GeminiApiClient::new(
        format!("http://{gemini_addr}"),
        "fake-gemini-key".to_string(),
        2_000,
    );
    let engine = TurnEngine::new_with_slots(
        cfg.clone(),
        state_dir.clone(),
        vec![slot1.clone(), slot2.clone()],
        Some(gemini_client),
        book,
        task_ledger,
        context_store,
        Some(mcp_pool),
        Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir)),
        logger,
    );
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

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 routing client");
    let chat_url = format!("http://{addr}/v1/chat/completions");

    // auto, default, and -YYYYMMDD date suffix resolve cleanly onto primary slot1.
    for (idx, model_name) in ["auto", "default", "claude-sonnet-4-5-20250929"]
        .iter()
        .enumerate()
    {
        let resp = client
            .post(&chat_url)
            .bearer_auth(C15_KEY)
            .header("x-molten-client-scope", format!("c15-alias-{idx}"))
            .json(&json!({
                "model": model_name,
                "stream": false,
                "messages": [{ "role": "user", "content": format!("alias-{idx}") }]
            }))
            .send()
            .await
            .expect("alias request");
        assert_eq!(resp.status().as_u16(), 200, "model={model_name}");
        assert_eq!(
            resp.headers()
                .get("x-molten-backend-slot")
                .and_then(|v| v.to_str().ok()),
            Some("slot1"),
            "model={model_name}"
        );
    }

    // Unknown models return 400 and never leak into gemini_api.
    for bad_model in ["unknown-c15-model", "claude-nonexistent-99"] {
        let resp = client
            .post(&chat_url)
            .bearer_auth(C15_KEY)
            .json(&json!({
                "model": bad_model,
                "stream": false,
                "messages": [{ "role": "user", "content": "hi" }]
            }))
            .send()
            .await
            .expect("bad model request");
        assert_eq!(resp.status().as_u16(), 400, "bad_model={bad_model}");
    }
    assert_eq!(
        gemini_hits.load(Ordering::SeqCst),
        0,
        "unknown models must never leak into gemini_api"
    );

    // Sticky failover: slot1 cools down -> lands on slot2 -> after cooldown expires, stays sticky on slot2.
    let s1_before_failover = s1_calls.load(Ordering::SeqCst);
    slot1.cool_down(&state_dir, 150, "c15-transient");
    let m1 = json!({ "role": "user", "content": "c15-sticky-1" });
    let r1 = client
        .post(&chat_url)
        .bearer_auth(C15_KEY)
        .header("x-molten-client-scope", "c15-sticky-scope")
        .json(&json!({
            "model": "claude-sonnet-4-5",
            "stream": false,
            "messages": [m1.clone()]
        }))
        .send()
        .await
        .expect("sticky turn 1");
    assert_eq!(r1.status().as_u16(), 200);
    assert_eq!(
        r1.headers()
            .get("x-molten-backend-slot")
            .and_then(|v| v.to_str().ok()),
        Some("slot2")
    );
    let sticky_sid = r1
        .headers()
        .get("x-molten-session-id")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
        .expect("sticky_sid");

    tokio::time::sleep(Duration::from_millis(220)).await;
    assert!(
        slot1.is_cooling_down().is_none(),
        "slot1 cooldown must have expired naturally"
    );

    let r2 = client
        .post(&chat_url)
        .bearer_auth(C15_KEY)
        .header("x-molten-client-scope", "c15-sticky-scope")
        .header("x-molten-session-id", &sticky_sid)
        .json(&json!({
            "model": "claude-sonnet-4-5",
            "stream": false,
            "messages": [
                m1.clone(),
                { "role": "assistant", "content": "from-slot2" },
                { "role": "user", "content": "c15-sticky-2" }
            ]
        }))
        .send()
        .await
        .expect("sticky turn 2");
    assert_eq!(r2.status().as_u16(), 200);
    assert_eq!(
        r2.headers()
            .get("x-molten-backend-slot")
            .and_then(|v| v.to_str().ok()),
        Some("slot2"),
        "healthy failover slot must stay sticky after slot1 cooldown expires"
    );
    assert_eq!(s1_calls.load(Ordering::SeqCst), s1_before_failover);

    // Explicit slot prefix switches back to slot1.
    let r3 = client
        .post(&chat_url)
        .bearer_auth(C15_KEY)
        .header("x-molten-client-scope", "c15-sticky-scope")
        .header("x-molten-session-id", &sticky_sid)
        .json(&json!({
            "model": "slot1/claude-sonnet-4-5",
            "stream": false,
            "messages": [
                m1,
                { "role": "assistant", "content": "from-slot2" },
                { "role": "user", "content": "c15-sticky-2" },
                { "role": "assistant", "content": "from-slot2" },
                { "role": "user", "content": "c15-explicit-back" }
            ]
        }))
        .send()
        .await
        .expect("explicit switch back");
    assert_eq!(r3.status().as_u16(), 200);
    assert_eq!(
        r3.headers()
            .get("x-molten-backend-slot")
            .and_then(|v| v.to_str().ok()),
        Some("slot1")
    );
    assert_eq!(s1_calls.load(Ordering::SeqCst), s1_before_failover + 1);
    assert_eq!(gemini_hits.load(Ordering::SeqCst), 0);

    engine.shutdown("c15_routing_end").await;
    let _ = shutdown_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), join).await;
    let _ = gemini_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), gemini_join).await;
}

async fn c15_run_molten(args: &[&str], envs: &[(&str, &Path)]) -> std::process::Output {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_molten"));
    cmd.args(args)
        .env_remove("MOLTEN_CONFIG")
        .env_remove("BRIDGE_CONFIG")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    tokio::time::timeout(Duration::from_secs(10), cmd.output())
        .await
        .unwrap_or_else(|_| panic!("molten {args:?} timed out after 10s"))
        .unwrap_or_else(|e| panic!("failed to run molten {args:?}: {e}"))
}

fn c15_arg_pair_value<'a>(args: &'a [Value], flag: &str) -> Option<&'a str> {
    args.windows(2).find_map(|pair| {
        if pair[0].as_str() == Some(flag) {
            pair[1].as_str()
        } else {
            None
        }
    })
}

#[tokio::test]
async fn c15_focused_convergence_connect_zero_401_and_mcp_only() {
    let tmp = tempdir().expect("c15 connect tempdir");
    let fake_home = tmp.path().join("fake_home");
    let empty_state = tmp.path().join("empty_state");
    let qdir_empty = tmp.path().join("qdir_empty");
    let ph_state = tmp.path().join("placeholder_state");
    let qdir_ph = tmp.path().join("qdir_placeholder");
    let claude_only_dir = tmp.path().join("claude_only");
    let qoder_only_dir = tmp.path().join("qoder_only");
    let dsh_only_home = tmp.path().join("dsh_only_home");
    for d in [
        &fake_home,
        &empty_state,
        &qdir_empty,
        &ph_state,
        &qdir_ph,
        &claude_only_dir,
        &qoder_only_dir,
        &dsh_only_home,
    ] {
        fs::create_dir_all(d).expect("create dir");
    }

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("reqwest client");
    let mcp_init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2025-03-26" }
    });

    // 1. Fresh empty state_dir without --key bootstraps config.toml and serves HTTP 200 (no 401 deadlock).
    let port1 = c13_free_port();
    let hub1 = format!("http://127.0.0.1:{port1}");
    let out1 = c15_run_molten(
        &[
            "connect",
            "qoder",
            "--hub",
            &hub1,
            "--dir",
            empty_state.to_str().expect("empty_state utf8"),
            "--client-dir",
            qdir_empty.to_str().expect("qdir_empty utf8"),
        ],
        &[("HOME", &fake_home)],
    )
    .await;
    assert!(
        out1.status.success(),
        "connect qoder (empty state) failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out1.stdout),
        String::from_utf8_lossy(&out1.stderr)
    );
    let cfg1_path = empty_state.join("config.toml");
    assert!(
        cfg1_path.is_file(),
        "expected bootstrapped {}",
        cfg1_path.display()
    );
    let cfg1 = MoltenConfig::load_from_path(&cfg1_path).expect("load cfg1");
    let key1 = cfg1.key.trim().to_string();
    assert!(
        !key1.is_empty() && key1 != "CHANGE_ME",
        "invalid cfg1.key={key1}"
    );
    assert!(
        key1.starts_with("molten_"),
        "expected generated molten_ key, got {key1}"
    );

    let q1_settings: Value = serde_json::from_str(
        &fs::read_to_string(qdir_empty.join("settings.json")).expect("read q1 settings"),
    )
    .expect("parse q1 settings");
    assert_eq!(
        q1_settings["providers"]["qoder-custom-molten"]["apiKey"].as_str(),
        Some(key1.as_str())
    );
    let q1_mcp: Value = serde_json::from_str(
        &fs::read_to_string(qdir_empty.join("mcp.json")).expect("read q1 mcp"),
    )
    .expect("parse q1 mcp");
    let q1_args = q1_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("q1 molten args");
    assert_eq!(c15_arg_pair_value(q1_args, "--key"), Some(key1.as_str()));

    let serve1_stderr = tmp.path().join("serve1_stderr.log");
    let mut serve1_cfg = cfg1.clone();
    // Avoid blocking on a real host ACP subprocess in start_server; keep key/host/port/features untouched.
    serve1_cfg.upstream = "qoder".to_string();
    let serve1_cfg_path = tmp.path().join("serve1_config.json");
    fs::write(
        &serve1_cfg_path,
        serde_json::to_string_pretty(&serve1_cfg).expect("serialize serve1 config"),
    )
    .expect("write serve1 config");
    let mut serve1 = c13_spawn_molten_serve(&empty_state, &serve1_cfg_path, &serve1_stderr, &[]);
    assert!(
        c12_wait_http_ready(&client, &format!("{hub1}/health"), Duration::from_secs(5)).await,
        "serve1 not ready; stderr={}",
        fs::read_to_string(&serve1_stderr).unwrap_or_default()
    );
    let (bad1, _) = c14_post_mcp(
        &client,
        &format!("{hub1}/v1/mcp"),
        "CHANGE_ME",
        &[],
        mcp_init.clone(),
    )
    .await;
    assert_eq!(bad1, 401, "placeholder key must be rejected");
    let (ok1, body1) = c14_post_mcp(
        &client,
        &format!("{hub1}/v1/mcp"),
        &key1,
        &[],
        mcp_init.clone(),
    )
    .await;
    assert_eq!(ok1, 200, "persisted key must authorize /v1/mcp: {body1}");
    assert_eq!(body1["result"]["serverInfo"]["name"], json!("molten"));
    c12_kill_child(&mut serve1).await;

    // 2. Explicit key = "CHANGE_ME" in config.toml is upgraded consistently and serves HTTP 200.
    let port2 = c13_free_port();
    let hub2 = format!("http://127.0.0.1:{port2}");
    let cfg2_path = ph_state.join("config.toml");
    fs::write(
        &cfg2_path,
        format!(
            "host = \"127.0.0.1\"\nport = {port2}\nkey = \"CHANGE_ME\"\nupstream = \"qoder\"\n"
        ),
    )
    .expect("write placeholder config.toml");
    let out2 = c15_run_molten(
        &[
            "connect",
            "qoder",
            "--hub",
            &hub2,
            "--dir",
            ph_state.to_str().expect("ph_state utf8"),
            "--client-dir",
            qdir_ph.to_str().expect("qdir_ph utf8"),
        ],
        &[("HOME", &fake_home)],
    )
    .await;
    assert!(
        out2.status.success(),
        "connect qoder (CHANGE_ME) failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out2.stdout),
        String::from_utf8_lossy(&out2.stderr)
    );
    let cfg2 = MoltenConfig::load_from_path(&cfg2_path).expect("reload cfg2");
    let key2 = cfg2.key.trim().to_string();
    assert!(
        !key2.is_empty() && key2 != "CHANGE_ME",
        "invalid cfg2.key={key2}"
    );
    assert!(
        key2.starts_with("molten_"),
        "expected upgraded molten_ key, got {key2}"
    );

    let q2_settings: Value = serde_json::from_str(
        &fs::read_to_string(qdir_ph.join("settings.json")).expect("read q2 settings"),
    )
    .expect("parse q2 settings");
    assert_eq!(
        q2_settings["providers"]["qoder-custom-molten"]["apiKey"].as_str(),
        Some(key2.as_str())
    );
    let q2_mcp: Value =
        serde_json::from_str(&fs::read_to_string(qdir_ph.join("mcp.json")).expect("read q2 mcp"))
            .expect("parse q2 mcp");
    let q2_args = q2_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("q2 molten args");
    assert_eq!(c15_arg_pair_value(q2_args, "--key"), Some(key2.as_str()));

    let serve2_stderr = tmp.path().join("serve2_stderr.log");
    let mut serve2 = c13_spawn_molten_serve(&ph_state, &cfg2_path, &serve2_stderr, &[]);
    assert!(
        c12_wait_http_ready(&client, &format!("{hub2}/health"), Duration::from_secs(5)).await,
        "serve2 not ready; stderr={}",
        fs::read_to_string(&serve2_stderr).unwrap_or_default()
    );
    let (bad2, _) = c14_post_mcp(
        &client,
        &format!("{hub2}/v1/mcp"),
        "CHANGE_ME",
        &[],
        mcp_init.clone(),
    )
    .await;
    assert_eq!(bad2, 401, "upgraded gateway must reject CHANGE_ME");
    let (ok2, body2) = c14_post_mcp(&client, &format!("{hub2}/v1/mcp"), &key2, &[], mcp_init).await;
    assert_eq!(ok2, 200, "upgraded key must authorize /v1/mcp: {body2}");
    assert_eq!(body2["result"]["serverInfo"]["name"], json!("molten"));
    c12_kill_child(&mut serve2).await;

    // 3. --mcp-only for claude, qoder, and dsh (isolated DSH_HOME).
    let claude_out = c15_run_molten(
        &[
            "connect",
            "claude",
            "--mcp-only",
            "--hub",
            &hub1,
            "--dir",
            empty_state.to_str().expect("empty_state utf8"),
            "--client-dir",
            claude_only_dir.to_str().expect("claude_only_dir utf8"),
        ],
        &[("HOME", &fake_home)],
    )
    .await;
    assert!(
        claude_out.status.success(),
        "connect claude --mcp-only failed: stderr={}",
        String::from_utf8_lossy(&claude_out.stderr)
    );
    assert!(claude_only_dir.join(".claude.json").is_file());
    assert!(!claude_only_dir.join("settings.json").exists());
    assert!(!claude_only_dir.join("molten.env").exists());
    assert!(!claude_only_dir.join("mcp.json").exists());
    let claude_mcp: Value = serde_json::from_str(
        &fs::read_to_string(claude_only_dir.join(".claude.json")).expect("read .claude.json"),
    )
    .expect("parse .claude.json");
    let claude_args = claude_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("claude molten args");
    assert_eq!(claude_args[0], json!("mcp"));
    assert_eq!(
        c15_arg_pair_value(claude_args, "--key"),
        Some(key1.as_str())
    );

    let orig_qoder_settings = r#"{"keep":"stay","providers":{"existing":{"id":"existing"}}}"#;
    fs::write(qoder_only_dir.join("settings.json"), orig_qoder_settings)
        .expect("write existing qoder settings");
    let molten_bin = env!("CARGO_BIN_EXE_molten");
    fs::write(
        qoder_only_dir.join("mcp.json"),
        serde_json::to_string_pretty(&json!({
            "mcpServers": {
                "molten_control": { "command": molten_bin, "args": ["control-mcp", "--hub", &hub1] },
                "old_plane": { "command": molten_bin, "args": ["plane-mcp", "--plane", "old_plane", "--hub", &hub1] },
                "molten": { "command": molten_bin, "args": ["mcp", "--hub", &hub1, "--plane", "old_plane"] }
            }
        }))
        .expect("serialize legacy qoder mcp.json"),
    )
    .expect("write legacy qoder mcp.json");
    let qoder_only_out = c15_run_molten(
        &[
            "connect",
            "qoder",
            "--mcp-only",
            "--hub",
            &hub1,
            "--dir",
            empty_state.to_str().expect("empty_state utf8"),
            "--client-dir",
            qoder_only_dir.to_str().expect("qoder_only_dir utf8"),
            "--plane",
            "c_next",
        ],
        &[("HOME", &fake_home)],
    )
    .await;
    assert!(
        qoder_only_out.status.success(),
        "connect qoder --mcp-only failed: stderr={}",
        String::from_utf8_lossy(&qoder_only_out.stderr)
    );
    assert_eq!(
        fs::read_to_string(qoder_only_dir.join("settings.json")).expect("read qoder settings"),
        orig_qoder_settings
    );
    let qoder_only_mcp: Value = serde_json::from_str(
        &fs::read_to_string(qoder_only_dir.join("mcp.json")).expect("read qoder mcp.json"),
    )
    .expect("parse qoder mcp.json");
    let q_servers = qoder_only_mcp["mcpServers"]
        .as_object()
        .expect("qoder mcpServers");
    assert_eq!(
        q_servers.len(),
        1,
        "expected only unified molten: {q_servers:?}"
    );
    assert!(!q_servers.contains_key("molten_control"));
    assert!(!q_servers.contains_key("old_plane"));
    let q_only_args = q_servers["molten"]["args"].as_array().expect("q_only args");
    assert_eq!(q_only_args[0], json!("mcp"));
    assert_eq!(c15_arg_pair_value(q_only_args, "--plane"), Some("c_next"));
    assert_eq!(
        c15_arg_pair_value(q_only_args, "--key"),
        Some(key1.as_str())
    );

    let dsh_only_out = c15_run_molten(
        &[
            "connect",
            "dsh",
            "--mcp-only",
            "--hub",
            &hub1,
            "--dir",
            empty_state.to_str().expect("empty_state utf8"),
            "--plane",
            "c_next",
        ],
        &[("HOME", &fake_home), ("DSH_HOME", &dsh_only_home)],
    )
    .await;
    assert!(
        dsh_only_out.status.success(),
        "connect dsh --mcp-only failed: stderr={}",
        String::from_utf8_lossy(&dsh_only_out.stderr)
    );
    assert!(!dsh_only_home.join("settings.json").exists());
    assert!(!dsh_only_home.join("molten.patch.yml").exists());
    assert!(!dsh_only_home.join("molten.env").exists());
    assert!(dsh_only_home.join("mcp.json").is_file());
    let dsh_mcp: Value = serde_json::from_str(
        &fs::read_to_string(dsh_only_home.join("mcp.json")).expect("read dsh mcp.json"),
    )
    .expect("parse dsh mcp.json");
    let dsh_args = dsh_mcp["mcpServers"]["molten"]["args"]
        .as_array()
        .expect("dsh molten args");
    assert_eq!(dsh_args[0], json!("mcp"));
    assert_eq!(c15_arg_pair_value(dsh_args, "--plane"), Some("c_next"));
    assert_eq!(c15_arg_pair_value(dsh_args, "--key"), Some(key1.as_str()));
}

#[tokio::test]
async fn c15_focused_convergence_tool_result_embedded_task_notification_ingested_and_never_buried()
{
    let four_line_reminder = |inner_xml: &str| {
        format!(
            "<system-reminder>\n[SYSTEM NOTIFICATION - NOT USER INPUT]\nThis is an automated background-task event, NOT a message from the user.\nDo NOT interpret this as user acknowledgement, confirmation, or response to any pending question.\nNo human input has been received; continue only if needed.\n{inner_xml}\n</system-reminder>"
        )
    };
    let make_lines = |min_bytes: usize| {
        let mut out = String::new();
        let mut line = 1usize;
        while out.len() < min_bytes {
            out.push_str(&format!(
                "{line}\tpub fn sample_line_{line}() -> usize {{ {line} }}\n"
            ));
            line += 1;
        }
        out.trim_end_matches('\n').to_string()
    };
    let total_text_bytes = |resp: &Value| -> usize {
        resp["content"]
            .as_array()
            .expect("mcp content array")
            .iter()
            .filter(|b| b["type"].as_str() == Some("text"))
            .map(|b| b["text"].as_str().unwrap_or("").len())
            .sum()
    };
    let query_task_status = |state_dir: &Path, task_id: &str| -> Option<String> {
        let conn = rusqlite::Connection::open(state_dir.join("state.db")).expect("open state.db");
        let mut stmt = conn
            .prepare("SELECT status FROM tasks WHERE task_id = ?1")
            .expect("prepare task status query");
        let mut rows = stmt
            .query(rusqlite::params![task_id])
            .expect("query task status");
        rows.next()
            .expect("next row")
            .map(|r| r.get::<_, String>(0).expect("status column"))
    };
    let run_single_tool = |tool_name: &'static str,
                           tool_schema: Value,
                           tool_args: Value,
                           tool_result: String,
                           client_sid: &'static str| async move {
        let captured: Arc<Mutex<Option<(u16, Value)>>> = Arc::new(Mutex::new(None));
        let cap_cl = captured.clone();
        let req_id = format!("req-{client_sid}");
        let script: PromptScript = Arc::new(move |sess, _blocks, _on_update| {
            let cap_cl = cap_cl.clone();
            let tool_args = tool_args.clone();
            let req_id = req_id.clone();
            Box::pin(async move {
                let url = sess.mcp_url.expect("mcp_url");
                let tok = sess.mcp_token.expect("mcp_token");
                let (code, val) = tokio::time::timeout(
                    Duration::from_secs(8),
                    call_internal_mcp(
                        &url,
                        &tok,
                        json!({
                            "method": "tools/call",
                            "requestId": req_id,
                            "conversationId": sess.session_id,
                            "name": tool_name,
                            "arguments": tool_args,
                        }),
                    ),
                )
                .await
                .expect("internal mcp tools/call timeout");
                *cap_cl.lock().unwrap() = Some((code, val));
                Ok(PromptOutcome {
                    response: "tool analyzed".into(),
                    stop_reason: Some("end_turn".into()),
                    usage: None,
                    image_direct_supported: None,
                })
            })
        });

        let gw = TestGateway::start(false, script).await;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client");
        let tools = json!([tool_schema]);
        let r1 = client
            .post(gw.url("/v1/chat/completions"))
            .bearer_auth(&gw.key)
            .header("x-session-id", client_sid)
            .json(&json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "tools": tools,
                "messages": [{ "role": "user", "content": format!("invoke {tool_name} ({client_sid})") }]
            }))
            .send()
            .await
            .expect("suspend chat request");
        assert_eq!(r1.status().as_u16(), 200);
        let molten_sid = r1
            .headers()
            .get("x-molten-session-id")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned)
            .expect("x-molten-session-id");
        let r1_json: Value = r1.json().await.expect("parse suspend response");
        assert_eq!(r1_json["choices"][0]["finish_reason"], json!("tool_calls"));
        let tool_calls = r1_json["choices"][0]["message"]["tool_calls"]
            .as_array()
            .expect("tool_calls")
            .clone();
        assert_eq!(tool_calls.len(), 1);
        let call_id = tool_calls[0]["id"]
            .as_str()
            .expect("tool call id")
            .to_string();

        let r2 = client
            .post(gw.url("/v1/chat/completions"))
            .bearer_auth(&gw.key)
            .header("x-session-id", client_sid)
            .header("x-molten-session-id", &molten_sid)
            .json(&json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "tools": tools,
                "messages": [
                    { "role": "user", "content": format!("invoke {tool_name} ({client_sid})") },
                    { "role": "assistant", "content": Value::Null, "tool_calls": tool_calls },
                    { "role": "tool", "tool_call_id": call_id, "content": tool_result }
                ]
            }))
            .send()
            .await
            .expect("resume chat request");
        assert_eq!(r2.status().as_u16(), 200);
        let _ = r2.json::<Value>().await.expect("parse resume response");

        let (mcp_code, mcp_resp) = captured
            .lock()
            .unwrap()
            .take()
            .expect("driver must receive internal mcp response");
        assert_eq!(mcp_code, 200, "mcp_resp={mcp_resp}");
        assert_ne!(mcp_resp["isError"], json!(true), "mcp_resp={mcp_resp}");
        (gw, molten_sid, mcp_resp)
    };

    let read_schema = json!({
        "type": "function",
        "function": {
            "name": "Read",
            "parameters": {
                "type": "object",
                "properties": { "file_path": { "type": "string" } }
            }
        }
    });
    let agent_schema = json!({
        "type": "function",
        "function": {
            "name": "Agent",
            "parameters": {
                "type": "object",
                "properties": { "prompt": { "type": "string" } }
            }
        }
    });

    // (a) 4 KiB Read + trailing 10 KiB Qoder 4-line preamble task-notification.
    {
        let read_4k = make_lines(4_096);
        assert!(read_4k.len() >= 4_096 && read_4k.len() < 4_600);
        let padding = "x".repeat(10_240);
        let tn_xml = format!(
            "<task-notification><task-id>task-read-10k</task-id><status>completed</status><summary>read done {padding}</summary></task-notification>"
        );
        let raw_tool = format!("{read_4k}\n\n{}\n", four_line_reminder(&tn_xml));
        let (_, expected_blks) =
            molten_core::history::extract_trailing_tool_task_notifications(&raw_tool);
        assert_eq!(expected_blks.len(), 1);
        let block_id = expected_blks[0].block_id.clone();

        let (mut gw, molten_sid, resp) = run_single_tool(
            "Read",
            read_schema.clone(),
            json!({ "file_path": "src/sample_4k.rs" }),
            raw_tool,
            "c15-tn-read-4k",
        )
        .await;

        assert_eq!(
            query_task_status(&gw.state_dir, "task-read-10k").as_deref(),
            Some("completed")
        );
        let ledger_rec = gw
            .engine
            .task_ledger
            .find("task-read-10k")
            .expect("task-read-10k in TaskLedger");
        assert_eq!(ledger_rec.status, "completed");
        let ctx_file = molten_core::context_store::context_dir_for(&gw.state_dir, &molten_sid)
            .expect("context dir")
            .join(format!("{block_id}.txt"));
        assert!(ctx_file.is_file(), "missing {}", ctx_file.display());

        let content = resp["content"].as_array().expect("content array");
        assert_eq!(content.len(), 2, "resp={resp}");
        let main_text = content[0]["text"].as_str().unwrap_or("");
        let notice_text = content[1]["text"].as_str().unwrap_or("");
        assert_eq!(main_text, read_4k);
        assert!(!main_text.contains("<task-notification>"));
        assert!(!main_text.contains(&padding));
        assert!(
            notice_text.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]")
                && notice_text.contains("task_id=task-read-10k")
                && notice_text.contains("status=completed")
                && notice_text.contains(&format!("[task-notification block={block_id}]")),
            "notice_text={notice_text}"
        );
        assert!(
            total_text_bytes(&resp) <= 8_192,
            "total text bytes={} > 8192",
            total_text_bytes(&resp)
        );
        let ctx_read = gw
            .engine
            .context_store
            .read_context_block_response(&molten_sid, &json!({ "block_id": block_id }));
        assert!(!ctx_read.is_error && ctx_read.text.contains("task-read-10k"));
        gw.stop().await;
    }

    // (b) 16 KiB single Read + trailing task-notification spills main text while total bytes <= 8,192 B.
    {
        let read_16k = make_lines(16_384);
        assert!(read_16k.len() >= 16_384);
        let tn_xml = "<task-notification><task-id>task-read-16k</task-id><status>completed</status><summary>read16k done</summary></task-notification>";
        let raw_tool = format!("{read_16k}\n\n{}\n", four_line_reminder(tn_xml));
        let (_, expected_blks) =
            molten_core::history::extract_trailing_tool_task_notifications(&raw_tool);
        assert_eq!(expected_blks.len(), 1);
        let block_id = expected_blks[0].block_id.clone();

        let (mut gw, molten_sid, resp) = run_single_tool(
            "Read",
            read_schema.clone(),
            json!({ "file_path": "src/sample_16k.rs" }),
            raw_tool,
            "c15-tn-read-16k",
        )
        .await;

        assert_eq!(
            query_task_status(&gw.state_dir, "task-read-16k").as_deref(),
            Some("completed")
        );
        let ctx_file = molten_core::context_store::context_dir_for(&gw.state_dir, &molten_sid)
            .expect("context dir")
            .join(format!("{block_id}.txt"));
        assert!(ctx_file.is_file(), "missing {}", ctx_file.display());

        let content = resp["content"].as_array().expect("content array");
        assert_eq!(content.len(), 2, "resp={resp}");
        let receipt: Value = serde_json::from_str(content[0]["text"].as_str().unwrap_or(""))
            .expect("spilled Read receipt json");
        assert_eq!(receipt["status"], json!("spilled"), "receipt={receipt}");
        let spill_path = PathBuf::from(receipt["output_file"].as_str().expect("spill output_file"));
        assert!(
            spill_path.is_file(),
            "missing spill file {}",
            spill_path.display()
        );
        let spill_name = spill_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("");
        assert!(
            spill_name.starts_with("spill-") && spill_name.ends_with(".txt"),
            "unexpected spill file name: {spill_name}"
        );
        let notice_text = content[1]["text"].as_str().unwrap_or("");
        assert!(
            notice_text.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]")
                && notice_text.contains("task_id=task-read-16k")
                && notice_text.contains("status=completed")
                && notice_text.contains(&format!("[task-notification block={block_id}]")),
            "notice_text={notice_text}"
        );
        assert!(
            total_text_bytes(&resp) <= 8_192,
            "total text bytes={} > 8192",
            total_text_bytes(&resp)
        );
        gw.stop().await;
    }

    // (c) Agent background launch handle + trailing completed task-notification preserves both.
    {
        let agent_tmp = tempdir().expect("agent tmp");
        let agent_out_path = agent_tmp.path().join("tasks/agent-task-789.output");
        let agent_handle = format!(
            "Async agent launched successfully.\nagentId: agent-sub-789 (internal ID)\noutput_file: {}",
            agent_out_path.display()
        );
        let tn_done = "<task-notification><task-id>task-done-456</task-id><status>completed</status><summary>prior done</summary></task-notification>";
        let raw_agent = format!("{agent_handle}\n\n{}\n", four_line_reminder(tn_done));

        let (mut gw, _molten_sid, resp) = run_single_tool(
            "Agent",
            agent_schema,
            json!({ "prompt": "run background check" }),
            raw_agent,
            "c15-tn-agent",
        )
        .await;

        assert_eq!(
            query_task_status(&gw.state_dir, "agent-task-789").as_deref(),
            Some("running")
        );
        assert_eq!(
            query_task_status(&gw.state_dir, "task-done-456").as_deref(),
            Some("completed")
        );
        let agent_rec = gw
            .engine
            .task_ledger
            .find("agent-task-789")
            .expect("agent record");
        assert_eq!(agent_rec.kind, "agent");
        assert_eq!(agent_rec.agent_id.as_deref(), Some("agent-sub-789"));

        let content = resp["content"].as_array().expect("content array");
        assert_eq!(content.len(), 2, "resp={resp}");
        let handle_json: Value = serde_json::from_str(content[0]["text"].as_str().unwrap_or(""))
            .expect("agent handle json");
        assert_eq!(handle_json["status"], json!("running"));
        assert_eq!(handle_json["kind"], json!("agent"));
        assert_eq!(handle_json["task_id"], json!("agent-task-789"));
        assert_eq!(handle_json["agent_id"], json!("agent-sub-789"));
        let notice_text = content[1]["text"].as_str().unwrap_or("");
        assert!(
            notice_text.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]")
                && notice_text.contains("task_id=task-done-456")
                && notice_text.contains("status=completed"),
            "notice_text={notice_text}"
        );
        gw.stop().await;
    }

    // (d) Read containing source-code literal [task-notification block=tn-72e81ba7730b] has zero false positives.
    {
        let source_body = concat!(
            "1\tlet doc = \"Use <system-reminder> for hooks\";\n",
            "2\tlet ptr = \"[task-notification block=tn-72e81ba7730b]\";\n",
            "3\tlet xml = \"<task-notification><task-id>fake-src-task</task-id><status>completed</status></task-notification>\";"
        )
        .to_string();

        let (mut gw, molten_sid, resp) = run_single_tool(
            "Read",
            read_schema,
            json!({ "file_path": "src/literal_source.rs" }),
            source_body.clone(),
            "c15-tn-source-literal",
        )
        .await;

        let content = resp["content"].as_array().expect("content array");
        assert_eq!(content.len(), 1, "resp={resp}");
        let text = content[0]["text"].as_str().unwrap_or("");
        assert_eq!(text, source_body);
        assert!(!text.contains("[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]"));

        let conn =
            rusqlite::Connection::open(gw.state_dir.join("state.db")).expect("open state.db");
        let task_rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM tasks", [], |r| r.get(0))
            .expect("count tasks");
        assert_eq!(
            task_rows, 0,
            "source literal must never insert into tasks table"
        );
        assert!(gw.engine.task_ledger.find("fake-src-task").is_none());
        assert!(gw.engine.task_ledger.find("tn-72e81ba7730b").is_none());
        if let Some(ctx_dir) =
            molten_core::context_store::context_dir_for(&gw.state_dir, &molten_sid)
            && ctx_dir.is_dir()
        {
            let tn_files: Vec<PathBuf> = fs::read_dir(&ctx_dir)
                .expect("read ctx_dir")
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("tn-") && n.ends_with(".txt"))
                })
                .collect();
            assert!(tn_files.is_empty(), "unexpected tn-* files: {tn_files:?}");
        }
        gw.stop().await;
    }
}

#[tokio::test]
async fn c15_focused_convergence_default_mcp_graft_token_takeover_and_new_session_isolation() {
    use molten_core::history::{conversation_scope, opening_of, text_fp};
    use molten_core::session::SessionEventKind;

    let assert_valid_graft_token = |tok: &str| {
        let hex = tok
            .strip_prefix("mgraft_")
            .unwrap_or_else(|| panic!("graftToken must start with mgraft_: {tok}"));
        assert_eq!(
            hex.len(),
            24,
            "graftToken hex suffix must be 24 chars: {tok}"
        );
        assert!(
            hex.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "graftToken hex suffix must be lowercase hex: {tok}"
        );
    };
    let preempt_events = |gw: &C14Gateway, sid: &str| {
        gw.engine
            .book
            .sync_session_events(sid, 0, 200)
            .expect("sync session events")
            .events
            .into_iter()
            .filter(|ev| ev.kind == SessionEventKind::SessionPreempted)
            .collect::<Vec<_>>()
    };
    let query_graft_target = |state_dir: &Path, client_scope: &str| -> Option<String> {
        let conn = rusqlite::Connection::open(state_dir.join("state.db")).expect("open state.db");
        let mut stmt = conn
            .prepare("SELECT session_id FROM session_scope_grafts WHERE client_scope = ?1")
            .expect("prepare session_scope_grafts query");
        let mut rows = stmt
            .query(rusqlite::params![client_scope])
            .expect("query session_scope_grafts");
        rows.next()
            .expect("next graft row")
            .map(|row| row.get::<_, String>(0).expect("session_id column"))
    };
    let branch_items = |gw: &C14Gateway, sid: &str| -> usize {
        gw.engine
            .book
            .all()
            .into_iter()
            .filter(|b| b.session_id == sid)
            .map(|b| b.items)
            .max()
            .unwrap_or_else(|| panic!("missing branch record for {sid}"))
    };

    let tmp = tempdir().expect("c15 graft tempdir");
    let state_dir = tmp.path().join("state");
    let default_models = vec![ModelEntry {
        id: "claude-sonnet-4-6".to_string(),
        name: "Claude Sonnet 4.6".to_string(),
    }];
    let mut gw = C14Gateway::start(
        state_dir.clone(),
        C15_KEY,
        C15RoutingDriver::new(
            "c15-graft",
            "c15-graft-ok",
            default_models,
            Arc::new(AtomicUsize::new(0)),
        ),
        "claude-code",
    )
    .await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 graft client");
    let chat_url = format!("{}/v1/chat/completions", gw.base_url());
    let messages_url = format!("{}/v1/messages", gw.base_url());
    let mcp_url = format!("{}/v1/mcp", gw.base_url());

    // 1. Window A creates short session sid_a (1 turn).
    let win_a1 = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-win-a")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "Window A short opening" }]
        }),
    )
    .await;
    assert_eq!(win_a1.status, 200, "win_a1={}", win_a1.body);
    let sid_a = win_a1.session.expect("sid_a");

    // 2. Window B (no x-molten-client-scope, only x-session-id) builds a longer branch sid_b.
    let b_u1 = json!({ "role": "user", "content": "Window B turn 1 opening" });
    let win_b1 = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-win-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [b_u1]
        }),
    )
    .await;
    assert_eq!(win_b1.status, 200, "win_b1={}", win_b1.body);
    let sid_b = win_b1.session.expect("sid_b");
    assert_ne!(sid_a, sid_b);
    let b_a1_text = win_b1.body["choices"][0]["message"]["content"]
        .as_str()
        .expect("win_b1 content")
        .to_string();
    let b_a1 = json!({ "role": "assistant", "content": b_a1_text });
    let b_u2 = json!({ "role": "user", "content": "Window B turn 2 follow-up" });
    let win_b2 = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-win-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [b_u1, b_a1, b_u2]
        }),
    )
    .await;
    assert_eq!(win_b2.status, 200, "win_b2={}", win_b2.body);
    assert_eq!(win_b2.session.as_deref(), Some(sid_b.as_str()));
    let b_a2_text = win_b2.body["choices"][0]["message"]["content"]
        .as_str()
        .expect("win_b2 content")
        .to_string();
    let b_a2 = json!({ "role": "assistant", "content": b_a2_text });
    assert!(
        branch_items(&gw, &sid_b) > branch_items(&gw, &sid_a),
        "sid_b ({}) must be longer than sid_a ({})",
        branch_items(&gw, &sid_b),
        branch_items(&gw, &sid_a)
    );

    // 3. Independent MCP process with mismatched x-molten-client-scope calls molten_session_activate.
    let (mcp_status, act_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[("x-molten-client-scope", "mcp-stdio-99999")],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "molten_session_activate",
                "arguments": { "session_id": sid_a }
            }
        }),
    )
    .await;
    assert_eq!(mcp_status, 200, "act_res={act_res}");
    assert_eq!(
        act_res["result"]["isError"],
        json!(false),
        "act_res={act_res}"
    );
    let act_sc = &act_res["result"]["structuredContent"];
    let act_token = act_sc["graftToken"]
        .as_str()
        .expect("structuredContent.graftToken")
        .to_string();
    assert_valid_graft_token(&act_token);
    let act_text = act_res["result"]["content"][0]["text"]
        .as_str()
        .expect("content[0].text")
        .to_string();
    assert!(
        act_text.contains(&act_token),
        "content[0].text must contain graftToken {act_token}: {act_text}"
    );
    let act_preempts = preempt_events(&gw, &sid_a);
    assert_eq!(act_preempts.len(), 1, "act_preempts={act_preempts:?}");
    let act_payload = act_preempts[0]
        .payload
        .as_ref()
        .expect("SessionPreempted payload");
    assert_eq!(act_payload["triggerSource"], json!("mcp_activate"));
    assert_eq!(act_payload["targetSessionId"], json!(sid_a));
    assert_eq!(act_payload["explicitTarget"], json!(true));

    // 4. Window B sends standard MCP tool loop (no x-molten-client-scope, no x-molten-session-id).
    let b_u3 = json!({ "role": "user", "content": "Activate session A via MCP" });
    let b_call_act = json!({
        "role": "assistant",
        "content": Value::Null,
        "tool_calls": [{
            "id": "call_mcp_act_1",
            "type": "function",
            "function": {
                "name": "mcp__molten__molten_session_activate",
                "arguments": serde_json::to_string(&json!({ "session_id": sid_a })).unwrap()
            }
        }]
    });
    let b_tool_act = json!({
        "role": "tool",
        "tool_call_id": "call_mcp_act_1",
        "content": act_text
    });
    let mut b_history = vec![b_u1.clone(), b_a1, b_u2, b_a2, b_u3, b_call_act, b_tool_act];
    let win_b_graft = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-win-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": b_history
        }),
    )
    .await;
    assert_eq!(win_b_graft.status, 200, "win_b_graft={}", win_b_graft.body);
    assert_eq!(
        win_b_graft.session.as_deref(),
        Some(sid_a.as_str()),
        "graftToken must route window B onto shorter sid_a over longer sid_b"
    );
    let win_b_fp = text_fp("qoder-real-win-b");
    let raw_scope_b = conversation_scope(&opening_of(std::slice::from_ref(&b_u1)), &win_b_fp);
    assert_eq!(
        query_graft_target(&state_dir, &raw_scope_b).as_deref(),
        Some(sid_a.as_str()),
        "session_scope_grafts must bind composite raw_scope_b -> sid_a"
    );
    assert_eq!(
        gw.engine
            .book
            .grafted_session_for_scope(&raw_scope_b)
            .map(|r| r.session_id),
        Some(sid_a.clone())
    );
    assert!(
        gw.engine
            .book
            .grafted_session_for_scope("qoder-real-win-b")
            .is_none()
            && gw
                .engine
                .book
                .grafted_session_for_scope(&win_b_fp)
                .is_none(),
        "must not graft bare x-session-id or its fingerprint"
    );
    let b_graft_reply = win_b_graft.body["choices"][0]["message"]["content"]
        .as_str()
        .expect("win_b_graft content")
        .to_string();
    b_history.push(json!({ "role": "assistant", "content": b_graft_reply }));

    // 5. Next two normal turns with full cumulative history stay monotonically on sid_a.
    for turn in 1..=2 {
        b_history
            .push(json!({ "role": "user", "content": format!("Window B post-graft turn {turn}") }));
        let cont = c14_post_chat_with_headers(
            &client,
            &chat_url,
            C15_KEY,
            &[("x-session-id", "qoder-real-win-b")],
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": b_history
            }),
        )
        .await;
        assert_eq!(cont.status, 200, "cont {turn}={}", cont.body);
        assert_eq!(
            cont.session.as_deref(),
            Some(sid_a.as_str()),
            "window B follow-up {turn} must stay on sid_a instead of reverting to longer sid_b"
        );
        let reply = cont.body["choices"][0]["message"]["content"]
            .as_str()
            .expect("cont content")
            .to_string();
        b_history.push(json!({ "role": "assistant", "content": reply }));
    }

    // 6. Independent window validates molten_session_sync(activate=true) one-time graftToken bridge.
    let sync_a = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-sync-a")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "Sync target short opening" }]
        }),
    )
    .await;
    assert_eq!(sync_a.status, 200, "sync_a={}", sync_a.body);
    let sid_s1 = sync_a.session.expect("sid_s1");

    let s_u1 = json!({ "role": "user", "content": "Sync window turn 1 opening" });
    let sync_b1 = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-sync-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [s_u1]
        }),
    )
    .await;
    assert_eq!(sync_b1.status, 200, "sync_b1={}", sync_b1.body);
    let sid_s2 = sync_b1.session.expect("sid_s2");
    assert_ne!(sid_s1, sid_s2);
    let s_a1 = json!({
        "role": "assistant",
        "content": sync_b1.body["choices"][0]["message"]["content"].as_str().expect("sync_b1 text")
    });
    let s_u2 = json!({ "role": "user", "content": "Sync window turn 2 follow-up" });
    let sync_b2 = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-sync-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [s_u1, s_a1, s_u2]
        }),
    )
    .await;
    assert_eq!(sync_b2.status, 200, "sync_b2={}", sync_b2.body);
    assert_eq!(sync_b2.session.as_deref(), Some(sid_s2.as_str()));
    assert!(branch_items(&gw, &sid_s2) > branch_items(&gw, &sid_s1));
    let s_a2 = json!({
        "role": "assistant",
        "content": sync_b2.body["choices"][0]["message"]["content"].as_str().expect("sync_b2 text")
    });

    let (sync_mcp_status, sync_res) = c14_post_mcp(
        &client,
        &mcp_url,
        C15_KEY,
        &[("x-molten-client-scope", "mcp-stdio-88888")],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "molten_session_sync",
                "arguments": {
                    "session_id": sid_s1,
                    "limit": 2,
                    "activate": true
                }
            }
        }),
    )
    .await;
    assert_eq!(sync_mcp_status, 200, "sync_res={sync_res}");
    assert_eq!(
        sync_res["result"]["isError"],
        json!(false),
        "sync_res={sync_res}"
    );
    let sync_sc = &sync_res["result"]["structuredContent"];
    let sync_token = sync_sc["graftToken"]
        .as_str()
        .expect("sync structuredContent.graftToken")
        .to_string();
    assert_valid_graft_token(&sync_token);
    assert_eq!(sync_sc["activation"]["graftToken"], json!(sync_token));
    let sync_text = sync_res["result"]["content"][0]["text"]
        .as_str()
        .expect("sync content[0].text")
        .to_string();
    assert!(
        sync_text.contains(&sync_token),
        "sync content[0].text must contain graftToken {sync_token}: {sync_text}"
    );
    let sync_preempts = preempt_events(&gw, &sid_s1);
    assert_eq!(sync_preempts.len(), 1, "sync_preempts={sync_preempts:?}");
    let sync_payload = sync_preempts[0]
        .payload
        .as_ref()
        .expect("sync SessionPreempted payload");
    assert_eq!(sync_payload["triggerSource"], json!("mcp_sync"));
    assert_eq!(sync_payload["targetSessionId"], json!(sid_s1));
    assert_eq!(sync_payload["explicitTarget"], json!(true));

    let mut s_history = vec![
        s_u1.clone(),
        s_a1,
        s_u2,
        s_a2,
        json!({ "role": "user", "content": "Sync and activate target session" }),
        json!({
            "role": "assistant",
            "content": Value::Null,
            "tool_calls": [{
                "id": "call_mcp_sync_1",
                "type": "function",
                "function": {
                    "name": "mcp__molten__molten_session_sync",
                    "arguments": serde_json::to_string(&json!({
                        "session_id": sid_s1,
                        "limit": 2,
                        "activate": true
                    })).unwrap()
                }
            }]
        }),
        json!({
            "role": "tool",
            "tool_call_id": "call_mcp_sync_1",
            "content": sync_text
        }),
    ];
    let sync_graft = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-sync-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": s_history
        }),
    )
    .await;
    assert_eq!(sync_graft.status, 200, "sync_graft={}", sync_graft.body);
    assert_eq!(sync_graft.session.as_deref(), Some(sid_s1.as_str()));
    let raw_scope_s = conversation_scope(&opening_of(&[s_u1]), &text_fp("qoder-real-sync-b"));
    assert_eq!(
        query_graft_target(&state_dir, &raw_scope_s).as_deref(),
        Some(sid_s1.as_str()),
        "session_scope_grafts must bind composite raw_scope_s -> sid_s1"
    );
    s_history.push(json!({
        "role": "assistant",
        "content": sync_graft.body["choices"][0]["message"]["content"].as_str().expect("sync_graft text")
    }));
    s_history.push(json!({ "role": "user", "content": "Sync window post-graft follow-up" }));
    let sync_cont = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-sync-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": s_history
        }),
    )
    .await;
    assert_eq!(sync_cont.status, 200, "sync_cont={}", sync_cont.body);
    assert_eq!(sync_cont.session.as_deref(), Some(sid_s1.as_str()));

    // 7. Replay rejection (window C) and composite-scope isolation on shared X-Session-Id (window D).
    let win_c = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-win-c")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [
                { "role": "user", "content": "Window C replay attempt" },
                {
                    "role": "assistant",
                    "content": Value::Null,
                    "tool_calls": [{
                        "id": "call_replay_1",
                        "type": "function",
                        "function": {
                            "name": "mcp__molten__molten_session_activate",
                            "arguments": "{}"
                        }
                    }]
                },
                { "role": "tool", "tool_call_id": "call_replay_1", "content": act_text }
            ]
        }),
    )
    .await;
    assert_eq!(win_c.status, 200, "win_c={}", win_c.body);
    let sid_c = win_c.session.expect("sid_c");
    assert_ne!(sid_c, sid_a, "replayed graftToken must not attach to sid_a");
    assert_ne!(
        sid_c, sid_b,
        "replayed graftToken must create a fresh session"
    );
    assert_ne!(sid_c, sid_s1);
    assert_ne!(sid_c, sid_s2);

    let win_d = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-real-win-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [{ "role": "user", "content": "Window D distinct opening sharing session header" }]
        }),
    )
    .await;
    assert_eq!(win_d.status, 200, "win_d={}", win_d.body);
    let sid_d = win_d.session.expect("sid_d");
    assert_ne!(
        sid_d, sid_a,
        "different opening under shared x-session-id must isolate"
    );
    assert_ne!(sid_d, sid_b);
    assert_ne!(sid_d, sid_c);

    // 8. Anthropic metadata.user_id extraction + inline /activate persistent multi-turn takeover.
    let pre_e_preempts = preempt_events(&gw, &sid_a).len();
    let anthropic_meta = json!({ "user_id": "{\"session_id\":\"claude-real-win-e\"}" });
    let e_u1 = json!({ "role": "user", "content": "/activate resume via anthropic metadata" });
    let win_e1 = c14_post_chat_with_headers(
        &client,
        &messages_url,
        C15_KEY,
        &[("x-molten-session-id", sid_a.as_str())],
        json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "stream": false,
            "metadata": anthropic_meta,
            "messages": [e_u1]
        }),
    )
    .await;
    assert_eq!(win_e1.status, 200, "win_e1={}", win_e1.body);
    assert_eq!(win_e1.session.as_deref(), Some(sid_a.as_str()));
    let e_preempts = preempt_events(&gw, &sid_a);
    assert_eq!(e_preempts.len(), pre_e_preempts + 1);
    let e_payload = e_preempts
        .last()
        .and_then(|ev| ev.payload.as_ref())
        .expect("anthropic inline preempt payload");
    assert_eq!(e_payload["triggerSource"], json!("inline_directive"));
    assert_eq!(e_payload["targetSessionId"], json!(sid_a));
    assert_eq!(e_payload["explicitTarget"], json!(true));
    let e_a1_text = win_e1.body["content"]
        .as_array()
        .and_then(|parts| parts.iter().find_map(|p| p["text"].as_str()))
        .expect("anthropic win_e1 text")
        .to_string();

    let win_e2 = c14_post_chat_with_headers(
        &client,
        &messages_url,
        C15_KEY,
        &[],
        json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "stream": false,
            "metadata": anthropic_meta,
            "messages": [
                e_u1,
                { "role": "assistant", "content": e_a1_text },
                { "role": "user", "content": "anthropic follow-up without directive" }
            ]
        }),
    )
    .await;
    assert_eq!(win_e2.status, 200, "win_e2={}", win_e2.body);
    assert_eq!(
        win_e2.session.as_deref(),
        Some(sid_a.as_str()),
        "anthropic metadata.user_id follow-up must stay grafted to sid_a"
    );
    assert_eq!(
        preempt_events(&gw, &sid_a).len(),
        pre_e_preempts + 1,
        "follow-up turn without leading /activate must not emit another preemption"
    );

    gw.stop().await;
}

#[tokio::test]
async fn c15_focused_convergence_cross_client_concurrent_anti_preemption_isolation() {
    use molten_core::history::{conversation_scope, digest16, opening_of, text_fp};
    use molten_core::session::SessionEventKind;

    struct C15HoldDriver {
        models: Vec<ModelEntry>,
        next_num: AtomicUsize,
        entered_tx: Mutex<Option<oneshot::Sender<()>>>,
        release_rx: Mutex<Option<oneshot::Receiver<()>>>,
        recorded: Arc<Mutex<Vec<(String, String)>>>,
        caps: CapabilitySnapshot,
    }

    #[async_trait]
    impl ReasoningDriver for C15HoldDriver {
        fn kind(&self) -> UpstreamKind {
            UpstreamKind::ClaudeCode
        }

        fn display_name(&self) -> &'static str {
            "c15-hold-driver"
        }

        fn capabilities(&self) -> CapabilitySnapshot {
            self.caps.clone()
        }

        fn set_capabilities(&self, _snapshot: CapabilitySnapshot) {}

        async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
            Ok(self.models.clone())
        }

        async fn new_session(
            &self,
            _opts: SessionOpenOptions,
        ) -> Result<OpenedSession, DriverError> {
            let n = self.next_num.fetch_add(1, Ordering::SeqCst);
            Ok(OpenedSession {
                session_id: format!("c15-iso-{n}"),
                models: self.models.clone(),
            })
        }

        async fn load_session(
            &self,
            session_id: &str,
            _opts: SessionOpenOptions,
        ) -> Result<OpenedSession, DriverError> {
            Ok(OpenedSession {
                session_id: session_id.to_string(),
                models: self.models.clone(),
            })
        }

        async fn set_model(&self, _session_id: &str, _model_id: &str) -> Result<(), DriverError> {
            Ok(())
        }

        async fn prompt(
            &self,
            session_id: &str,
            blocks: Vec<PromptBlock>,
            _timeout_ms: u64,
            _on_update: UpdateCallback,
        ) -> Result<PromptOutcome, DriverError> {
            let text = c12_prompt_text(&blocks);
            self.recorded
                .lock()
                .expect("recorded lock")
                .push((session_id.to_string(), text.clone()));
            let response = if text.contains("HOLD_DSH") {
                if let Some(tx) = self.entered_tx.lock().expect("entered_tx lock").take() {
                    let _ = tx.send(());
                }
                let rx = self.release_rx.lock().expect("release_rx lock").take();
                if let Some(rx) = rx {
                    let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
                }
                "dsh-hold-ok".to_string()
            } else {
                "c15-iso-ok".to_string()
            };
            Ok(PromptOutcome {
                response,
                stop_reason: Some("end_turn".to_string()),
                usage: None,
                image_direct_supported: None,
            })
        }

        fn cancel(&self, _session_id: &str) {}

        async fn close_session(&self, _session_id: &str, _timeout_ms: u64) {}

        async fn shutdown(&self) {}
    }

    let preempt_events = |gw: &C14Gateway, sid: &str| {
        gw.engine
            .book
            .sync_session_events(sid, 0, 200)
            .expect("sync session events")
            .events
            .into_iter()
            .filter(|ev| ev.kind == SessionEventKind::SessionPreempted)
            .collect::<Vec<_>>()
    };
    let latest_seq_of = |gw: &C14Gateway, sid: &str| -> u64 {
        gw.engine
            .book
            .sync_session_events(sid, 0, 200)
            .expect("sync session events")
            .latest_seq
    };

    let tmp = tempdir().expect("c15 iso tempdir");
    let state_dir = tmp.path().join("state");
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let recorded: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let driver = Arc::new(C15HoldDriver {
        models: vec![ModelEntry {
            id: "claude-sonnet-4-6".to_string(),
            name: "Claude Sonnet 4.6".to_string(),
        }],
        next_num: AtomicUsize::new(1),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
        recorded: recorded.clone(),
        caps: MoltenConfig::default().default_capabilities(),
    });
    let mut gw = C14Gateway::start(state_dir, C15_KEY, driver, "claude-code").await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("c15 iso client");
    let chat_url = format!("{}/v1/chat/completions", gw.base_url());

    // 1. Clients A (DSH) and B (Qoder) concurrently establish separate sessions.
    let dsh_u1 = json!({ "role": "user", "content": "DSH live session opening" });
    let qoder_u1 = json!({ "role": "user", "content": "Qoder live session opening" });
    let (dsh_seed, qoder_seed) = tokio::join!(
        c14_post_chat_with_headers(
            &client,
            &chat_url,
            C15_KEY,
            &[("x-session-id", "dsh-live-a")],
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": [dsh_u1]
            }),
        ),
        c14_post_chat_with_headers(
            &client,
            &chat_url,
            C15_KEY,
            &[("x-session-id", "qoder-live-b")],
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": [qoder_u1]
            }),
        )
    );
    assert_eq!(dsh_seed.status, 200, "dsh_seed={}", dsh_seed.body);
    assert_eq!(qoder_seed.status, 200, "qoder_seed={}", qoder_seed.body);
    let sid_dsh = dsh_seed.session.expect("sid_dsh");
    let sid_qoder = qoder_seed.session.expect("sid_qoder");
    assert_ne!(sid_dsh, sid_qoder);
    let dsh_a1 = json!({
        "role": "assistant",
        "content": dsh_seed.body["choices"][0]["message"]["content"].as_str().expect("dsh_seed text")
    });
    let qoder_a1 = json!({
        "role": "assistant",
        "content": qoder_seed.body["choices"][0]["message"]["content"].as_str().expect("qoder_seed text")
    });
    let dsh_init_seq = latest_seq_of(&gw, &sid_dsh);
    let qoder_init_seq = latest_seq_of(&gw, &sid_qoder);
    assert_eq!(preempt_events(&gw, &sid_dsh).len(), 0);
    assert_eq!(preempt_events(&gw, &sid_qoder).len(), 0);

    // Keep sid_dsh actively in flight while window C fires dangerous prompts.
    let hold_client = client.clone();
    let hold_url = chat_url.clone();
    let hold_u2 = json!({ "role": "user", "content": "HOLD_DSH keep this turn in flight" });
    let hold_messages = vec![dsh_u1.clone(), dsh_a1.clone(), hold_u2.clone()];
    let hold_task = tokio::spawn(async move {
        c14_post_chat_with_headers(
            &hold_client,
            &hold_url,
            C15_KEY,
            &[("x-session-id", "dsh-live-a")],
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": hold_messages
            }),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
        .await
        .expect("DSH HOLD_DSH turn must enter driver")
        .expect("entered_rx sender dropped");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut saw_in_flight = false;
    while tokio::time::Instant::now() < deadline {
        let (st, doc) = c14_get_json_with_key(
            &client,
            &format!("{}/v1/sessions/{sid_dsh}", gw.base_url()),
            C15_KEY,
        )
        .await;
        if st == 200 && doc["inFlight"] == json!(true) {
            saw_in_flight = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_in_flight,
        "sid_dsh must be inFlight while window C runs"
    );

    // 2. Third window / subagent C sends three high-risk inputs without x-molten-session-id.
    let activate_tag = concat!("<", "molten-activate/>");
    let mid_doc = format!("请分析文档中的 {activate_tag} 标记为何不应误触发抢占");
    let code_block = format!(
        "请解释以下配置片段：\n```xml\n{activate_tag}\n```\n以及行内 `{activate_tag}` 的语义"
    );
    let bare_cmd = "/activate inspect status".to_string();
    let mut c_sessions = Vec::new();
    for (label, content, expect_tag_preserved) in [
        ("mid-doc", mid_doc, true),
        ("code-block", code_block, true),
        ("bare-cmd", bare_cmd, false),
    ] {
        let reply = c14_post_chat_with_headers(
            &client,
            &chat_url,
            C15_KEY,
            &[("x-session-id", "subagent-c")],
            json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": [{ "role": "user", "content": content }]
            }),
        )
        .await;
        assert_eq!(reply.status, 200, "window C ({label})={}", reply.body);
        let sid_c = reply.session.expect("sid_c");
        assert_ne!(
            sid_c, sid_dsh,
            "window C ({label}) must not preempt sid_dsh"
        );
        assert_ne!(
            sid_c, sid_qoder,
            "window C ({label}) must not preempt sid_qoder"
        );
        if expect_tag_preserved {
            let prompts = recorded.lock().expect("recorded lock");
            let saw_literal = prompts
                .iter()
                .any(|(sid, txt)| sid == &sid_c && txt.contains(activate_tag));
            assert!(
                saw_literal,
                "non-leading marker in {label} must stay intact in driver prompt"
            );
        }
        c_sessions.push(sid_c);
    }

    // 3. Zero preemptions on sid_dsh and sid_qoder; both continue cleanly on their own sessions.
    assert_eq!(preempt_events(&gw, &sid_dsh).len(), 0);
    assert_eq!(preempt_events(&gw, &sid_qoder).len(), 0);
    assert!(
        latest_seq_of(&gw, &sid_dsh) >= dsh_init_seq,
        "sid_dsh latest_seq must not regress"
    );
    assert_eq!(
        latest_seq_of(&gw, &sid_qoder),
        qoder_init_seq,
        "sid_qoder latest_seq must remain untouched"
    );

    let _ = release_tx.send(());
    let hold_reply = tokio::time::timeout(Duration::from_secs(5), hold_task)
        .await
        .expect("HOLD_DSH task join timeout")
        .expect("HOLD_DSH join");
    assert_eq!(hold_reply.status, 200, "hold_reply={}", hold_reply.body);
    assert_eq!(hold_reply.session.as_deref(), Some(sid_dsh.as_str()));
    assert_eq!(
        hold_reply.body["choices"][0]["message"]["content"],
        json!("dsh-hold-ok")
    );
    let dsh_a2 = json!({ "role": "assistant", "content": "dsh-hold-ok" });

    let dsh_cont = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "dsh-live-a")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [
                dsh_u1,
                dsh_a1,
                hold_u2,
                dsh_a2,
                { "role": "user", "content": "DSH normal follow-up" }
            ]
        }),
    )
    .await;
    assert_eq!(dsh_cont.status, 200, "dsh_cont={}", dsh_cont.body);
    assert_eq!(dsh_cont.session.as_deref(), Some(sid_dsh.as_str()));

    let qoder_cont = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[("x-session-id", "qoder-live-b")],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [
                qoder_u1,
                qoder_a1,
                { "role": "user", "content": "Qoder normal follow-up" }
            ]
        }),
    )
    .await;
    assert_eq!(qoder_cont.status, 200, "qoder_cont={}", qoder_cont.body);
    assert_eq!(qoder_cont.session.as_deref(), Some(sid_qoder.as_str()));
    assert_eq!(preempt_events(&gw, &sid_dsh).len(), 0);
    assert_eq!(preempt_events(&gw, &sid_qoder).len(), 0);

    // 4. Explicit target takeover by client D hits only sid_dsh and records full audit payload.
    let d_u1 = json!({ "role": "user", "content": "/activate takeover dsh explicitly" });
    let d_takeover = c14_post_chat_with_headers(
        &client,
        &chat_url,
        C15_KEY,
        &[
            ("x-session-id", "client-d-explicit"),
            ("x-molten-session-id", sid_dsh.as_str()),
        ],
        json!({
            "model": "claude-sonnet-4-6",
            "stream": false,
            "messages": [d_u1.clone()]
        }),
    )
    .await;
    assert_eq!(d_takeover.status, 200, "d_takeover={}", d_takeover.body);
    assert_eq!(d_takeover.session.as_deref(), Some(sid_dsh.as_str()));

    let dsh_preempts = preempt_events(&gw, &sid_dsh);
    assert_eq!(dsh_preempts.len(), 1, "dsh_preempts={dsh_preempts:?}");
    let payload = dsh_preempts[0]
        .payload
        .as_ref()
        .expect("explicit takeover payload");
    let expected_initiator = digest16(&conversation_scope(
        &opening_of(&[d_u1]),
        &text_fp("client-d-explicit"),
    ));
    assert_eq!(payload["initiatorScope"], json!(expected_initiator));
    assert_eq!(payload["targetSessionId"], json!(sid_dsh));
    assert_eq!(payload["triggerSource"], json!("inline_directive"));
    assert_eq!(payload["explicitTarget"], json!(true));
    assert_eq!(preempt_events(&gw, &sid_qoder).len(), 0);
    assert!(
        c_sessions
            .iter()
            .all(|sid| sid != &sid_dsh && sid != &sid_qoder)
    );

    gw.stop().await;
}
