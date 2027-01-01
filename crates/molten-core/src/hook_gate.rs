use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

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

pub const CODEX_GATE_HOOK_TIMEOUT_SEC: u64 = 10;
pub const CODEX_GATE_TRUST_KEY: &str = "/<session-flags>/config.toml:pre_tool_use:0:0";

// Field declaration order must match Codex's canonical sorted-key JSON byte layout.
#[derive(Serialize)]
struct CodexHookIdentity<'a> {
    event_name: &'static str,
    hooks: [CodexHookHandler<'a>; 1],
    matcher: &'static str,
}

#[derive(Serialize)]
struct CodexHookHandler<'a> {
    #[serde(rename = "async")]
    is_async: bool,
    command: &'a str,
    #[serde(rename = "onFailure")]
    on_failure: &'static str,
    timeout: u64,
    #[serde(rename = "type")]
    kind: &'static str,
}

pub fn codex_pre_tool_use_trusted_hash(command: &str) -> String {
    let identity = CodexHookIdentity {
        event_name: "pre_tool_use",
        hooks: [CodexHookHandler {
            is_async: false,
            command,
            on_failure: "block",
            timeout: CODEX_GATE_HOOK_TIMEOUT_SEC,
            kind: "command",
        }],
        matcher: "*",
    };
    let bytes = serde_json::to_vec(&identity).expect("codex hook identity serializes");
    format!("sha256:{}", hex::encode(Sha256::digest(&bytes)))
}

fn codex_mcp_prefixes(allowed_mcp_servers: &[String]) -> Vec<String> {
    let mut prefixes: Vec<String> = allowed_mcp_servers
        .iter()
        .map(|s| s.trim().trim_end_matches('_'))
        .filter(|s| !s.is_empty())
        .map(|s| format!("mcp__{s}__"))
        .collect();
    prefixes.sort();
    prefixes.dedup();
    prefixes
}

pub fn codex_pre_tool_use_output(
    input: &Value,
    allowed_mcp_servers: &[String],
    allow_all_mcp: bool,
) -> Value {
    let name = input.get("tool_name").and_then(Value::as_str).unwrap_or("");
    let prefixes = codex_mcp_prefixes(allowed_mcp_servers);
    let allowed = if allow_all_mcp {
        name.starts_with("mcp__") && name.len() > 4
    } else {
        prefixes
            .iter()
            .any(|p| name.starts_with(p.as_str()) && name.len() > p.len())
    };
    if allowed {
        return json!({});
    }

    let shown = if name.is_empty() { "unknown" } else { name };
    let reason = if allow_all_mcp {
        format!(
            "Native tool \"{shown}\" is disabled by the harness gate. Use the connected MCP tools (mcp__*) to perform host actions instead."
        )
    } else if prefixes.is_empty() {
        format!(
            "Tool \"{shown}\" is disabled by the harness MCP-only gate and no loopback MCP server is attached to this session. Do not call native tools; complete the task in plain text or report the missing capability."
        )
    } else {
        let listed = prefixes
            .iter()
            .map(|p| format!("{p}*"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "Tool \"{shown}\" is disabled by the harness MCP-only gate. Perform host actions only via the attached harness MCP tools ({listed}); built-in native tools and other MCP servers are not allowed."
        )
    };

    json!({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": reason,
        }
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_trusted_hash_matches_codex_normalized_identity_oracle() {
        assert_eq!(
            codex_pre_tool_use_trusted_hash("/bin/echo test-onfail"),
            "sha256:385fb22efeefc56344895874933f9a7c9212153fbb0e955f12c2f09c37158824"
        );
        let a = codex_pre_tool_use_trusted_hash("/usr/local/bin/molten hook-gate 'a\"b'");
        let b = codex_pre_tool_use_trusted_hash("/usr/local/bin/molten hook-gate 'a\"c'");
        assert_ne!(a, b);
        assert!(a.starts_with("sha256:") && a.len() == 71);
    }

    #[test]
    fn codex_gate_only_allows_exact_mcp_prefixes() {
        let allowed = vec!["local_mcp".to_string(), "team.srv".to_string()];
        let allow = json!({"tool_name": "mcp__local_mcp__ping_local"});
        assert_eq!(
            codex_pre_tool_use_output(&allow, &allowed, false),
            json!({})
        );
        assert_eq!(
            codex_pre_tool_use_output(
                &json!({"tool_name": "mcp__team.srv__read"}),
                &allowed,
                false
            ),
            json!({})
        );

        for bad in [
            "mcp__local_mcp__",
            "mcp__local_mcp_evil__ping",
            "mcp__other__ping",
            "apply_patch",
            "exec_command",
            "list_mcp_resources",
            "read_mcp_resource",
            "mcp__",
            "",
        ] {
            let out = codex_pre_tool_use_output(&json!({"tool_name": bad}), &allowed, false);
            assert_eq!(
                out.pointer("/hookSpecificOutput/permissionDecision")
                    .and_then(Value::as_str),
                Some("deny"),
                "expected deny for {bad}"
            );
            assert!(
                out.pointer("/hookSpecificOutput/permissionDecisionReason")
                    .and_then(Value::as_str)
                    .is_some_and(|r| !r.is_empty())
            );
            assert!(out.get("decision").is_none());
        }
        assert_eq!(
            codex_pre_tool_use_output(&Value::Null, &allowed, false)
                .pointer("/hookSpecificOutput/permissionDecision")
                .and_then(Value::as_str),
            Some("deny")
        );
    }

    #[test]
    fn codex_gate_allow_all_mcp_still_blocks_native_tools() {
        assert_eq!(
            codex_pre_tool_use_output(&json!({"tool_name": "mcp__user_srv__run"}), &[], true),
            json!({})
        );
        assert_eq!(
            codex_pre_tool_use_output(&json!({"tool_name": "apply_patch"}), &[], true)
                .pointer("/hookSpecificOutput/permissionDecision")
                .and_then(Value::as_str),
            Some("deny")
        );
    }
}
