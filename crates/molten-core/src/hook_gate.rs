use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::store::{ensure_dir_0700, write_json_atomic};

static MCP_SCHEMA_PATH_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|/)antigravity-cli/mcp/[^/]+/.+").expect("valid mcp schema regex")
});
static WINDOWS_ABS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z]:/").expect("valid win abs regex"));
static NATIVE_SUBAGENT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:invoke|define|manage)_subagents?$|^swarm$|^run_workflow$")
        .expect("valid native subagent regex")
});

fn normalize_posix_path(slashed: &str) -> String {
    let is_abs = slashed.starts_with('/');
    let (drive_prefix, rest) = if WINDOWS_ABS_RE.is_match(slashed) {
        (&slashed[..2], &slashed[2..])
    } else {
        ("", slashed)
    };
    let trailing_slash = slashed.ends_with('/');
    let mut stack: Vec<&str> = Vec::new();
    for seg in rest.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            if let Some(last) = stack.last()
                && *last != ".."
            {
                stack.pop();
            } else if !is_abs && drive_prefix.is_empty() {
                stack.push("..");
            }
        } else {
            stack.push(seg);
        }
    }
    let joined = stack.join("/");
    let mut out = if !drive_prefix.is_empty() {
        format!("{drive_prefix}/{joined}")
    } else if is_abs {
        format!("/{joined}")
    } else {
        joined
    };
    if trailing_slash && !out.ends_with('/') {
        out.push('/');
    }
    out
}

pub fn is_allowed_mcp_schema_read(file_path: &str) -> bool {
    if file_path.is_empty() || file_path.contains('\0') {
        return false;
    }
    if file_path.split(['/', '\\']).any(|seg| seg == "..") {
        return false;
    }
    let slashed = file_path.replace('\\', "/");
    let is_abs = slashed.starts_with('/') || WINDOWS_ABS_RE.is_match(&slashed);
    if !is_abs || slashed.ends_with('/') {
        return false;
    }
    let normalized = normalize_posix_path(&slashed);
    if normalized.ends_with('/') || normalized.split('/').any(|s| s == "..") {
        return false;
    }
    MCP_SCHEMA_PATH_RE.is_match(&normalized)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaudeHookSpecificOutput {
    pub hook_event_name: String,
    pub permission_decision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub permission_decision_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookDecision {
    pub decision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(rename = "hookSpecificOutput", skip_serializing_if = "Option::is_none")]
    pub hook_specific_output: Option<ClaudeHookSpecificOutput>,
}

pub fn hook_decision(input: &Value) -> HookDecision {
    let tool_call = input.get("toolCall");
    let is_claude_dialect =
        input.get("tool_name").is_some() || input.get("hook_event_name").is_some();
    let name = tool_call
        .and_then(|tc| tc.get("name"))
        .and_then(Value::as_str)
        .or_else(|| input.get("tool_name").and_then(Value::as_str))
        .unwrap_or("");
    let args = tool_call
        .and_then(|tc| tc.get("args"))
        .or_else(|| input.get("tool_input"));
    let file_path = args
        .and_then(|a| {
            a.get("Path")
                .or_else(|| a.get("file_path"))
                .or_else(|| a.get("path"))
        })
        .and_then(Value::as_str)
        .unwrap_or("");

    let allowed = name == "call_mcp_tool"
        || name.starts_with("mcp_")
        || (name == "read_file" && is_allowed_mcp_schema_read(file_path));

    if allowed {
        return HookDecision {
            decision: "allow".to_string(),
            reason: None,
            hook_specific_output: is_claude_dialect.then(|| ClaudeHookSpecificOutput {
                hook_event_name: "PreToolUse".to_string(),
                permission_decision: "allow".to_string(),
                permission_decision_reason: None,
            }),
        };
    }

    let reason = if name == "read_file" {
        "Native tool \"read_file\" is restricted to reading MCP tool schemas under /antigravity-cli/mcp/ (mcpOnly). For all other files (workspace, user, or saved output files), use the harness file-read tool via the current local_mcp_* server listed under <mcp_servers>; inspect its tools or call harness_control_plane({\"section\":\"capabilities\"}) to see all available capabilities.".to_string()
    } else if NATIVE_SUBAGENT_RE.is_match(name) {
        format!(
            "Native tool \"{name}\" is disabled (mcpOnly); sub-agent delegation must go through the current local_mcp_* server listed under <mcp_servers>. Call harness_control_plane({{\"section\":\"agents\"}}) on that current server to inspect the harness sub-agent tools and available subagent_type definitions before delegating. If no sub-agent tool exists in local_mcp, complete the work directly without it."
        )
    } else {
        let shown = if name.is_empty() { "unknown" } else { name };
        format!(
            "Native tool \"{shown}\" is disabled (mcpOnly); all host actions must go through the current local_mcp_* server listed under <mcp_servers> (never reuse an older local_mcp_* server name from history). Inspect its tools or call harness_control_plane ({{\"section\":\"capabilities\"}} for all tools & catalogs, or \"agents\"/\"skills\"/\"mcp\" for a targeted view; and local_mcp.mcp_list if present for external MCP servers). If no equivalent capability exists in local_mcp, continue without it."
        )
    };

    HookDecision {
        decision: "deny".to_string(),
        reason: Some(reason.clone()),
        hook_specific_output: is_claude_dialect.then(|| ClaudeHookSpecificOutput {
            hook_event_name: "PreToolUse".to_string(),
            permission_decision: "deny".to_string(),
            permission_decision_reason: Some(reason),
        }),
    }
}

#[derive(Debug, Clone)]
pub struct McpOnlyWorkspace {
    pub workspace_dir: PathBuf,
    pub hooks_path: PathBuf,
}

pub fn prepare_mcp_only_workspace(
    dir: &Path,
    port: u16,
    exe_path: &Path,
) -> io::Result<McpOnlyWorkspace> {
    if port == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "prepare_mcp_only_workspace: port must be 1..=65535",
        ));
    }
    let workspace_dir = dir.join("workspace");
    let agent_dir = workspace_dir.join(".agents");
    ensure_dir_0700(&workspace_dir)?;
    ensure_dir_0700(&agent_dir)?;

    let url = format!("http://127.0.0.1:{port}/internal/hook");
    let exe_quoted = serde_json::to_string(&exe_path.to_string_lossy().to_string())
        .unwrap_or_else(|_| format!("\"{}\"", exe_path.display()));
    let url_quoted = serde_json::to_string(&url).unwrap_or_else(|_| format!("\"{url}\""));
    let command = format!("{exe_quoted} hook-gate --url {url_quoted}");

    let rule = json!([
        {
            "matcher": "*",
            "hooks": [
                {
                    "type": "command",
                    "command": command,
                    "timeout": 10
                }
            ]
        }
    ]);
    let agy_hooks = json!({
        "mcp-only": {
            "PreToolUse": rule.clone()
        }
    });
    let claude_hooks = json!({
        "hooks": {
            "PreToolUse": rule
        }
    });

    let hooks_path = agent_dir.join("hooks.json");
    write_json_atomic(&hooks_path, &agy_hooks)?;
    write_json_atomic(&workspace_dir.join("hooks.json"), &claude_hooks)?;
    Ok(McpOnlyWorkspace {
        workspace_dir,
        hooks_path,
    })
}
