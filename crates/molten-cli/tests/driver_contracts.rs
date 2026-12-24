use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use molten_core::config::MoltenConfig;
use molten_drivers::DriverError;
use molten_drivers::gemini_api::{GeminiApiClient, convert_openai_to_gemini, extract_gemini_chunk};
use serde_json::{Value, json};

#[cfg(unix)]
#[tokio::test]
async fn driver_contract_claude_code() {
    use std::collections::HashMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;

    use molten_core::config::UpstreamKind;
    use molten_core::history::PromptBlock;
    use molten_drivers::ReasoningDriver;
    use molten_drivers::SessionOpenOptions;
    use molten_drivers::claude_code::ClaudeCodeHarnessDriver;
    use tempfile::tempdir;

    if !Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let cwd = state_dir.join("workspace");
    fs::create_dir_all(&cwd).expect("mkdir workspace");
    let log_path = state_dir.join("claude_calls.jsonl");
    let script_path = state_dir.join("fake_claude.py");
    let script = r#"#!/usr/bin/env python3
import json, os, sys

log_path = os.environ["FAKE_CLAUDE_LOG"]
argv = sys.argv[1:]
prompt = sys.stdin.read()
with open(log_path, "a", encoding="utf-8") as f:
    f.write(json.dumps({"argv": argv, "prompt": prompt}) + "\n")

if "--tools" not in argv or "--strict-mcp-config" not in argv or "--mcp-config" not in argv:
    sys.stderr.write("missing native tool lockdown flags\n")
    sys.exit(2)
if argv[argv.index("--tools") + 1] != "":
    sys.stderr.write("native tools were not disabled\n")
    sys.exit(2)

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

emit({"type": "stream_event", "event": {"delta": {"type": "thinking_delta", "thinking": "Checking workspace."}}})
emit({"type": "stream_event", "event": {"delta": {"type": "text_delta", "text": "Hello "}}})
emit({"type": "assistant", "message": {"content": [{"type": "text", "text": "Hello world"}]}})
emit({"type": "result", "result": "Hello world", "usage": {"input_tokens": 12, "cache_read_input_tokens": 3, "output_tokens": 5, "thinking_tokens": 2}})
"#;
    fs::write(&script_path, script).expect("write fake claude script");
    let mut perms = fs::metadata(&script_path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).expect("chmod fake claude script");

    let cfg = MoltenConfig {
        upstream: "claude-code".into(),
        claude: molten_core::config::ClaudeDriverConfig {
            bin: script_path.to_string_lossy().to_string(),
            disable_native_tools: true,
            strict_mcp: true,
            models: vec!["claude-sonnet-4-6".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let extra_env = HashMap::from([(
        "FAKE_CLAUDE_LOG".to_string(),
        log_path.to_string_lossy().to_string(),
    )]);
    let driver = ClaudeCodeHarnessDriver::new(&cfg, &cfg.claude, state_dir.clone(), cwd, extra_env);
    assert_eq!(driver.kind(), UpstreamKind::ClaudeCode);
    assert_eq!(driver.display_name(), "claude-code");
    let models = driver.list_models().await.expect("list_models");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "claude-sonnet-4-6");

    let opened = driver
        .new_session(SessionOpenOptions {
            mcp_servers: vec![json!({
                "name": "local_mcp",
                "command": "/bin/echo",
                "args": []
            })],
            timeout_ms: 5_000,
            ..Default::default()
        })
        .await
        .expect("new_session");
    assert!(!opened.session_id.is_empty());
    let mcp_config_path = state_dir
        .join("claude-mcp")
        .join(format!("mcp-{}.json", opened.session_id));
    assert!(
        mcp_config_path.is_file(),
        "per-session MCP config must be written"
    );

    let updates = Arc::new(Mutex::new(Vec::<Value>::new()));
    let updates_cl = updates.clone();
    let outcome = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Say hello.".into(),
            }],
            5_000,
            Box::new(move |u| updates_cl.lock().expect("updates").push(u)),
        )
        .await
        .expect("first prompt");
    assert_eq!(outcome.response, "Hello world");
    assert_eq!(outcome.stop_reason.as_deref(), Some("end_turn"));
    let usage = outcome.usage.expect("usage");
    assert_eq!(usage.input_tokens, 12);
    assert_eq!(usage.cached_read_tokens, 3);
    assert_eq!(usage.output_tokens, 5);
    assert_eq!(usage.thought_tokens, 2);
    let captured = updates.lock().expect("updates").clone();
    assert!(captured.iter().any(|u| {
        u["sessionUpdate"] == "agent_thought_chunk" && u["content"]["text"] == "Checking workspace."
    }));
    assert!(captured.iter().any(|u| {
        u["sessionUpdate"] == "agent_message_chunk" && u["content"]["text"] == "Hello "
    }));

    let outcome2 = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "Again.".into(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect("second prompt");
    assert_eq!(outcome2.response, "Hello world");

    let raw = fs::read_to_string(&log_path).expect("read claude call log");
    let calls: Vec<Value> = raw
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("claude call json"))
        .collect();
    assert_eq!(calls.len(), 2);
    let argv0: Vec<&str> = calls[0]["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let argv1: Vec<&str> = calls[1]["argv"]
        .as_array()
        .expect("argv")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(argv0.contains(&"--session-id"));
    assert!(argv0.contains(&opened.session_id.as_str()));
    assert!(!argv0.contains(&"--resume"));
    assert!(argv1.contains(&"--resume"));
    assert!(argv1.contains(&opened.session_id.as_str()));
    assert!(!argv1.contains(&"--session-id"));
    for argv in [&argv0, &argv1] {
        let tools_idx = argv
            .iter()
            .position(|arg| *arg == "--tools")
            .expect("--tools flag");
        assert_eq!(argv[tools_idx + 1], "");
        assert!(argv.contains(&"--strict-mcp-config"));
        assert!(argv.contains(&"--mcp-config"));
        assert!(argv.contains(&"--model"));
    }

    driver.close_session(&opened.session_id, 2_000).await;
    assert!(
        !mcp_config_path.exists(),
        "close_session must remove per-session MCP config"
    );
    driver.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn driver_contract_claude_code_cancelled_first_turn_resumes_next_prompt() {
    use std::collections::HashMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;
    use std::time::Duration;

    use molten_core::history::PromptBlock;
    use molten_drivers::ReasoningDriver;
    use molten_drivers::SessionOpenOptions;
    use molten_drivers::claude_code::ClaudeCodeHarnessDriver;
    use tempfile::tempdir;

    if !Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let state_dir = tmp.path().to_path_buf();
    let cwd = state_dir.join("workspace");
    fs::create_dir_all(&cwd).expect("mkdir workspace");
    let log_path = state_dir.join("claude_cancel_calls.jsonl");
    let ready_path = state_dir.join("first_started");
    let script_path = state_dir.join("fake_claude_cancel.py");
    let script = r#"#!/usr/bin/env python3
import json, os, sys, time

log_path = os.environ["FAKE_CLAUDE_LOG"]
ready_path = os.environ["FAKE_CLAUDE_READY"]
argv = sys.argv[1:]
prompt = sys.stdin.read()
with open(log_path, "a", encoding="utf-8") as f:
    f.write(json.dumps({"argv": argv, "prompt": prompt}) + "\n")

if "--session-id" in argv:
    with open(ready_path, "w", encoding="utf-8") as f:
        f.write("started\n")
    time.sleep(30)
    sys.exit(0)

if "--resume" not in argv:
    sys.stderr.write("expected --resume after cancelled first turn\n")
    sys.exit(2)

sys.stdout.write(json.dumps({"type": "result", "result": "resumed ok"}) + "\n")
sys.stdout.flush()
"#;
    fs::write(&script_path, script).expect("write fake cancel script");
    let mut perms = fs::metadata(&script_path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script_path, perms).expect("chmod fake cancel script");

    let cfg = MoltenConfig {
        upstream: "claude-code".into(),
        claude: molten_core::config::ClaudeDriverConfig {
            bin: script_path.to_string_lossy().to_string(),
            disable_native_tools: true,
            strict_mcp: false,
            models: vec!["claude-sonnet-4-6".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let extra_env = HashMap::from([
        (
            "FAKE_CLAUDE_LOG".to_string(),
            log_path.to_string_lossy().to_string(),
        ),
        (
            "FAKE_CLAUDE_READY".to_string(),
            ready_path.to_string_lossy().to_string(),
        ),
    ]);
    let driver = ClaudeCodeHarnessDriver::new(&cfg, &cfg.claude, state_dir, cwd, extra_env);
    let opened = driver
        .new_session(SessionOpenOptions::default())
        .await
        .expect("new_session");

    let driver_cl = driver.clone();
    let sid = opened.session_id.clone();
    let first = tokio::spawn(async move {
        driver_cl
            .prompt(
                &sid,
                vec![PromptBlock::Text {
                    text: "first interrupted turn".into(),
                }],
                10_000,
                Box::new(|_| {}),
            )
            .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ready_path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first child did not start"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    driver.cancel(&opened.session_id);
    let outcome1 = tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("first prompt join timeout")
        .expect("first prompt join")
        .expect("cancelled prompt returns Ok");
    assert_eq!(outcome1.stop_reason.as_deref(), Some("cancelled"));

    let outcome2 = driver
        .prompt(
            &opened.session_id,
            vec![PromptBlock::Text {
                text: "follow-up after interrupt".into(),
            }],
            5_000,
            Box::new(|_| {}),
        )
        .await
        .expect("second prompt after cancel must succeed with --resume");
    assert_eq!(outcome2.response, "resumed ok");

    let raw = fs::read_to_string(&log_path).expect("read cancel call log");
    let calls: Vec<Value> = raw
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("call json"))
        .collect();
    assert_eq!(calls.len(), 2);
    let argv0: Vec<&str> = calls[0]["argv"]
        .as_array()
        .expect("argv0")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let argv1: Vec<&str> = calls[1]["argv"]
        .as_array()
        .expect("argv1")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(argv0.contains(&"--session-id"));
    assert!(!argv0.contains(&"--resume"));
    assert!(argv1.contains(&"--resume"));
    assert!(!argv1.contains(&"--session-id"));

    driver.shutdown().await;
}

#[tokio::test]
async fn driver_contract_gemini_api() {
    let captured: Arc<Mutex<Vec<(String, String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let capture = captured.clone();
    let app = Router::new().fallback(move |req: Request| {
        let capture = capture.clone();
        async move {
            let method = req.method().to_string();
            let path = req.uri().path().to_string();
            let query = req.uri().query().unwrap_or("").to_string();
            let key = req
                .headers()
                .get("x-goog-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let body_bytes = to_bytes(req.into_body(), 10 * 1024 * 1024)
                .await
                .unwrap_or_default();
            let body_val: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
            capture.lock().expect("capture").push((
                format!("{method} {path}?{query}"),
                key,
                body_val,
            ));
            if method == "GET" && path == "/v1beta/models" {
                return (
                    StatusCode::OK,
                    axum::Json(json!({
                        "models": [
                            {"name": "models/gemini-2.5-pro", "supportedGenerationMethods": ["generateContent", "countTokens"]},
                            {"name": "models/text-embedding-004", "supportedGenerationMethods": ["embedContent"]}
                        ]
                    })),
                )
                    .into_response();
            }
            if method == "POST" && path == "/v1beta/models/gemini-2.5-pro:generateContent" {
                return (
                    StatusCode::OK,
                    axum::Json(json!({
                        "candidates": [{"content": {"parts": [{"text": "Hello from Gemini"}]}, "finishReason": "STOP"}],
                        "usageMetadata": {"promptTokenCount": 11, "candidatesTokenCount": 7, "totalTokenCount": 18}
                    })),
                )
                    .into_response();
            }
            if method == "POST" && path == "/v1beta/models/gemini-2.5-pro:streamGenerateContent" {
                let sse = concat!(
                    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
                    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"},{\"functionCall\":{\"name\":\"Read\",\"args\":{\"file_path\":\"/a.rs\"}}}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":12,\"candidatesTokenCount\":2,\"totalTokenCount\":14}}\n\n"
                );
                return Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from(sse))
                    .expect("sse response");
            }
            if method == "POST" && path == "/v1beta/models/rate-limited:generateContent" {
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    axum::Json(json!({
                        "error": {
                            "message": "quota exceeded",
                            "details": [{"retryDelay": "1.5s"}]
                        }
                    })),
                )
                    .into_response();
            }
            (StatusCode::NOT_FOUND, axum::Json(json!({"error": {"message": "not found"}})))
                .into_response()
        }
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock gemini api");
    let addr = listener.local_addr().expect("mock addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = GeminiApiClient::new(format!("http://{addr}/v1beta"), "test-key".into(), 5_000);
    let models = client.list_models().await.expect("list_models");
    assert_eq!(models, vec!["gemini-2.5-pro".to_string()]);

    let generated = client
        .generate(
            "gemini-2.5-pro",
            &json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}),
        )
        .await
        .expect("generate");
    assert_eq!(
        generated["candidates"][0]["content"]["parts"][0]["text"],
        "Hello from Gemini"
    );

    let mut streamed = String::new();
    let mut tool_calls = Vec::new();
    let mut last_usage: Option<Value> = None;
    client
        .stream_chunks("gemini-2.5-pro", &json!({"contents": []}), |chunk| {
            let (text, calls, usage) = extract_gemini_chunk(&chunk);
            streamed.push_str(&text);
            tool_calls.extend(calls);
            if usage.is_some() {
                last_usage = usage;
            }
        })
        .await
        .expect("stream_chunks");
    assert_eq!(streamed, "Hello");
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_calls[0]["function"]["name"], "Read");
    assert_eq!(
        last_usage.expect("usage")["prompt_tokens"].as_u64(),
        Some(12)
    );

    let err = client
        .generate("rate-limited", &json!({"contents": []}))
        .await
        .expect_err("rate-limited must fail");
    match err {
        DriverError::UpstreamHttp {
            status,
            message,
            retry_after_ms,
        } => {
            assert_eq!(status, 429);
            assert_eq!(retry_after_ms, Some(1500));
            assert!(message.contains("quota exceeded"), "message={message}");
        }
        other => panic!("unexpected driver error: {other:?}"),
    }

    let captured = captured.lock().expect("capture").clone();
    let models_req = captured
        .iter()
        .find(|(req, _, _)| req.starts_with("GET /v1beta/models?"))
        .expect("models request captured");
    assert_eq!(models_req.1, "test-key");
    let generate_req = captured
        .iter()
        .find(|(req, _, _)| req.starts_with("POST /v1beta/models/gemini-2.5-pro:generateContent"))
        .expect("generate request captured");
    assert_eq!(generate_req.1, "test-key");
    assert_eq!(generate_req.2["contents"][0]["parts"][0]["text"], "hi");
    let stream_req = captured
        .iter()
        .find(|(req, _, _)| {
            req.starts_with("POST /v1beta/models/gemini-2.5-pro:streamGenerateContent")
        })
        .expect("stream request captured");
    assert!(
        stream_req.0.contains("alt=sse"),
        "stream req={}",
        stream_req.0
    );

    let http = client.http_client();
    let cfg = MoltenConfig::default();
    let body = json!({
        "model": "gemini-2.5-pro",
        "reasoning_effort": "high",
        "messages": [
            {"role": "system", "content": "Be precise."},
            {"role": "user", "content": "Inspect /workspace/a.rs"}
        ],
        "tools": [{
            "type": "function",
            "function": {
                "name": "Read",
                "description": "read file",
                "parameters": {
                    "type": "object",
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "additionalProperties": false,
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"]
                }
            }
        }]
    });
    let (converted, stats) = convert_openai_to_gemini(http, &body, &cfg).await;
    assert!(stats.entries >= 1);
    assert_eq!(
        converted["systemInstruction"]["parts"][0]["text"],
        "Be precise."
    );
    assert_eq!(
        converted["tools"][0]["functionDeclarations"][0]["name"],
        "Read"
    );
    let params = &converted["tools"][0]["functionDeclarations"][0]["parameters"];
    assert!(params.get("$schema").is_none());
    assert!(params.get("additionalProperties").is_none());
    assert_eq!(params["properties"]["file_path"]["type"], "string");
    assert_eq!(
        converted["generationConfig"]["thinkingConfig"]["thinkingBudget"],
        24576
    );

    let mut no_tools_body = body.clone();
    no_tools_body["tool_choice"] = json!("none");
    let (converted_none, _) = convert_openai_to_gemini(http, &no_tools_body, &cfg).await;
    assert!(converted_none.get("tools").is_none());

    server.abort();
}
