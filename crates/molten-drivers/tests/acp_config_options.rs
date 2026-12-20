use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

use molten_core::config::{AcpDriverConfig, AcpProfile, MoltenConfig};
use molten_drivers::acp::AcpHarnessDriver;
use molten_drivers::{ReasoningDriver, SessionOpenOptions};
use serde_json::Value;
use tempfile::tempdir;

#[tokio::test]
async fn acp_config_options_use_thought_level_id() {
    let python_ok = Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    if !python_ok {
        return;
    }

    let tmp = tempdir().expect("tempdir");
    let script_path = tmp.path().join("fake_agy_acp.py");
    let calls_log = tmp.path().join("calls.jsonl");
    let script = r#"#!/usr/bin/env python3
import json, sys

log_path = sys.argv[1]
sessions = {}

def config_options(model, effort):
    return [
        {
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": model,
            "options": [
                {"value": "gemini-4-neon", "name": "Gemini Neon"},
                {"value": "gemini-4-carbon", "name": "Gemini Carbon"},
            ],
        },
        {
            "id": "thought_level",
            "name": "Thinking Level",
            "category": "thought_level",
            "type": "select",
            "currentValue": effort,
            "options": [
                {"value": "low", "name": "Low"},
                {"value": "medium", "name": "Medium"},
                {"value": "high", "name": "High"},
                {"value": "xhigh", "name": "Extra"},
            ],
        },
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
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif method == "session/new":
        sid = f"acp-sess-{len(sessions) + 1}"
        sessions[sid] = {"model": "gemini-4-neon", "effort": "high"}
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": sid,
                "configOptions": config_options("gemini-4-neon", "high"),
            },
        })
    elif method == "session/set_config_option":
        sid = params.get("sessionId")
        cid = params.get("configId")
        val = params.get("value")
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"configId": cid, "value": val}) + "\n")
        st = sessions[sid]
        if cid == "model":
            st["model"] = val
        elif cid == "thought_level":
            st["effort"] = val
        else:
            send({
                "jsonrpc": "2.0",
                "id": rid,
                "error": {"code": -32602, "message": f"Unknown config option: {cid}"},
            })
            continue
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {"configOptions": config_options(st["model"], st["effort"])},
        })
    elif method == "session/close":
        send({"jsonrpc": "2.0", "id": rid, "result": {"closed": True}})
    else:
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
"#;
    fs::write(&script_path, script).expect("write fake acp script");

    let mut cfg = MoltenConfig {
        upstream: "acp".into(),
        ..Default::default()
    };
    cfg.acp = AcpDriverConfig {
        bin: "python3".into(),
        profile: Some(AcpProfile::Generic),
        args: vec![
            script_path.to_string_lossy().to_string(),
            calls_log.to_string_lossy().to_string(),
        ],
        mcp_only: false,
        ..Default::default()
    };

    let driver = AcpHarnessDriver::new(
        &cfg,
        &cfg.acp,
        PathBuf::from(tmp.path()),
        HashMap::new(),
        None,
    );
    let opened = driver
        .new_session(SessionOpenOptions {
            timeout_ms: 10_000,
            ..Default::default()
        })
        .await
        .expect("new_session");
    assert!(!opened.session_id.is_empty());

    driver
        .set_model(&opened.session_id, "gemini-4-carbon-low")
        .await
        .expect("set_model carbon-low must use thought_level, not reasoning_effort");
    driver
        .set_model(&opened.session_id, "gemini-4-neon-xhigh")
        .await
        .expect("set_model neon-xhigh must use thought_level, not reasoning_effort");

    let calls: Vec<Value> = fs::read_to_string(&calls_log)
        .expect("calls log")
        .lines()
        .map(|l| serde_json::from_str(l).expect("json line"))
        .collect();
    let pairs: Vec<(&str, &str)> = calls
        .iter()
        .filter_map(|c| Some((c["configId"].as_str()?, c["value"].as_str()?)))
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("model", "gemini-4-carbon"),
            ("thought_level", "low"),
            ("model", "gemini-4-neon"),
            ("thought_level", "xhigh"),
        ]
    );

    driver.close_session(&opened.session_id, 2_000).await;
    driver.shutdown().await;
}
