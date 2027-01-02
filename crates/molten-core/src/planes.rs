use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use url::Url;

/// Argument key carrying the target plane id.
pub const MOLTEN_PLANE_ARG_KEY: &str = "_molten_plane";
/// Reserved internal param key marking a separated execution plane whose remote catalog is
/// exposed as a client-callable molten execution MCP endpoint.
pub const MOLTEN_CLIENT_MCP_PARAM_KEY: &str = "_molten_client_mcp";
/// Reserved internal param key listing client-local tool names disabled while the plane is active.
pub const MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY: &str = "_molten_disabled_client_tools";
const MOLTEN_INTERNAL_PARAM_PREFIX: &str = "_molten_";
pub const MOLTEN_PLANES_HEADER: &str = "x-molten-planes";
pub const MOLTEN_PLANES_JSON_HEADER: &str = "x-molten-planes-json";
pub const MOLTEN_WORKSPACE_HEADER: &str = "x-molten-workspace";
/// Request header declaring an activation request for the addressed session.
pub const MOLTEN_ACTIVATE_HEADER: &str = "x-molten-activate";
pub const SESSION_PLANES_FILE: &str = crate::store::STATE_DB_FILENAME;

/// South-bound control-plane tools exempt from plane argument injection.
pub const MOLTEN_CONTROL_TOOL_NAMES: [&str; 17] = [
    "molten_plane_list",
    "molten_plane_upsert",
    "molten_plane_delete",
    "molten_session_list",
    "molten_session_bind_planes",
    "molten_vault_status",
    "molten_vault_add_pattern",
    "molten_vault_set_policy",
    "molten_state_get",
    "molten_session_get",
    "molten_session_context_get",
    "molten_workspace_list",
    "molten_workspace_bind",
    "molten_workspace_unbind",
    "molten_session_activate",
    "molten_session_sync",
    "molten_call",
];

fn default_inject_plane_key() -> bool {
    true
}

/// One execution plane: loopback server id plus the standard params locked onto calls routed through it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionPlaneSpec {
    pub id: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub params: Map<String, Value>,
    #[serde(default = "default_inject_plane_key", alias = "inject_plane_key")]
    pub inject_plane_key: bool,
}

impl ExecutionPlaneSpec {
    /// Marks the plane as a separated execution plane that exposes its remote tool catalog as a
    /// client-callable molten execution MCP; `false` clears the reserved policy flag from params.
    pub fn with_client_mcp(mut self, enabled: bool) -> Self {
        if enabled {
            self.params
                .insert(MOLTEN_CLIENT_MCP_PARAM_KEY.to_string(), Value::Bool(true));
        } else {
            self.params.remove(MOLTEN_CLIENT_MCP_PARAM_KEY);
        }
        self
    }

    /// Returns true when the separated client-MCP policy flag is set on this plane.
    pub fn is_client_mcp(&self) -> bool {
        self.params
            .get(MOLTEN_CLIENT_MCP_PARAM_KEY)
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// Replaces the client-local tool names to disable while this plane is active; an empty list
    /// clears the reserved policy key from params.
    pub fn with_disabled_client_tools(mut self, tools: Vec<String>) -> Self {
        if tools.is_empty() {
            self.params.remove(MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY);
        } else {
            self.params.insert(
                MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY.to_string(),
                Value::Array(tools.into_iter().map(Value::String).collect()),
            );
        }
        self
    }

    /// Returns the configured client-local tool names disabled while this plane is active.
    pub fn disabled_client_tools(&self) -> Vec<String> {
        self.params
            .get(MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY)
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Remote HTTP MCP endpoint binding for an execution plane (kept separate from
/// `ExecutionPlaneSpec.params` so transport URLs are never injected into tool arguments).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaneEndpointSpec {
    #[serde(alias = "plane_id")]
    pub plane_id: String,
    #[serde(alias = "mcp_url")]
    pub mcp_url: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "auth_env",
        alias = "mcp_auth_env"
    )]
    pub auth_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "ssh_key")]
    pub ssh_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "ssh_auth")]
    pub ssh_auth: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaneResolveError {
    InvalidHeader(String),
    InvalidPlaneId(String),
    UnknownPlane(String),
    ForbiddenPlane(String),
}

impl fmt::Display for PlaneResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHeader(msg) => write!(f, "invalid execution plane header: {msg}"),
            Self::InvalidPlaneId(id) => write!(f, "invalid execution plane id: {id}"),
            Self::UnknownPlane(id) => write!(f, "unknown execution plane: {id}"),
            Self::ForbiddenPlane(id) => write!(f, "execution plane not allowed: {id}"),
        }
    }
}

impl std::error::Error for PlaneResolveError {}

/// Which routing tier supplied the resolved target execution plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlaneRouteSource {
    HeaderOverride,
    SessionBinding,
    WorkspaceBinding,
    GlobalDefault,
    ClientFallback,
}

impl PlaneRouteSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HeaderOverride => "header-override",
            Self::SessionBinding => "session-binding",
            Self::WorkspaceBinding => "workspace-binding",
            Self::GlobalDefault => "global-default",
            Self::ClientFallback => "client-fallback",
        }
    }
}

/// Persistent mapping from a normalized workspace directory to an execution plane id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspacePlaneBinding {
    pub workspace: String,
    pub plane_id: String,
}

/// Outcome of resolving a request's target execution plane across all routing tiers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedPlaneTarget {
    pub plane: Option<ExecutionPlaneSpec>,
    pub source: PlaneRouteSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_workspace: Option<String>,
}

/// Plane id syntax: `^[a-z0-9][a-z0-9_-]{0,31}$`.
pub fn is_valid_plane_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 32
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
}

/// Splits a `<model>@<plane>` selector on the last `@` and returns the trimmed `(model, plane)`
/// pair. Returns `None` unless the model part is non-empty without any remaining `@` and the
/// plane part is a valid plane id.
pub fn split_model_plane_selector(raw_model: &str) -> Option<(&str, &str)> {
    let (base, plane) = raw_model.trim().rsplit_once('@')?;
    let base = base.trim();
    let plane = plane.trim();
    if base.is_empty() || base.contains('@') || !is_valid_plane_id(plane) {
        return None;
    }
    Some((base, plane))
}

const INLINE_ACTIVATE_TAG_SELF: &str = "<molten-activate/>";
const INLINE_ACTIVATE_TAG_PAIR: &str = "<molten-activate></molten-activate>";
const INLINE_ACTIVATE_DIRECTIVE: &str = "/activate";
const INLINE_ACTIVATE_FALLBACK_PROMPT: &str = "Continue from the current session state.";

fn activate_directive_remainder(text: &str) -> Option<&str> {
    let remainder = text.strip_prefix(INLINE_ACTIVATE_DIRECTIVE)?;
    match remainder.chars().next() {
        Some(ch) if !ch.is_whitespace() => None,
        _ => Some(remainder),
    }
}

fn skip_leading_yaml_frontmatter(text: &str) -> &str {
    let Some(mut cursor) = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))
    else {
        return text;
    };
    while !cursor.is_empty() {
        let (line, after) = match cursor.split_once('\n') {
            Some((line, after)) => (line, after),
            None => (cursor, ""),
        };
        if line.strip_suffix('\r').unwrap_or(line) == "---" {
            return after.trim_start();
        }
        cursor = after;
    }
    text
}

fn strip_leading_activate_tag(text: &str) -> Option<&str> {
    let remainder = text
        .strip_prefix(INLINE_ACTIVATE_TAG_PAIR)
        .or_else(|| text.strip_prefix(INLINE_ACTIVATE_TAG_SELF))?;
    match remainder.chars().next() {
        Some(ch) if !ch.is_whitespace() => None,
        _ => Some(remainder),
    }
}

/// Recognizes an inline activation request at the start of `text` and returns the prompt text
/// after the leading activation marker(s) are stripped.
///
/// After leading whitespace and an optional single closed YAML frontmatter block (`---\n...\n---`
/// or CRLF equivalent) are skipped, the input must begin with either `INLINE_ACTIVATE_TAG_PAIR`,
/// `INLINE_ACTIVATE_TAG_SELF`, or `/activate`, each immediately followed by whitespace or end of
/// input. A single complementary trailing marker immediately after the first is also stripped.
/// Returns `None` otherwise; an empty remainder after stripping yields the fallback prompt
/// `Continue from the current session state.`.
pub fn extract_inline_activate_directive(text: &str) -> Option<String> {
    let head = skip_leading_yaml_frontmatter(text.trim_start());
    let remainder = if let Some(after_tag) = strip_leading_activate_tag(head) {
        let rest = after_tag.trim_start();
        activate_directive_remainder(rest).unwrap_or(rest)
    } else {
        let after_cmd = activate_directive_remainder(head)?;
        let rest = after_cmd.trim_start();
        strip_leading_activate_tag(rest).unwrap_or(rest)
    };
    let cleaned = remainder.trim();
    if cleaned.is_empty() {
        Some(INLINE_ACTIVATE_FALLBACK_PROMPT.to_string())
    } else {
        Some(cleaned.to_string())
    }
}

const BUILTIN_SINGLE_UNDERSCORE_SERVERS: [&str; 2] = ["molten_control", "local_mcp"];

fn match_single_underscore_server<'a>(
    rest: &'a str,
    server: &str,
) -> Option<(usize, Option<(&'a str, &'a str)>)> {
    let server = server.trim();
    if server.is_empty() {
        return None;
    }
    if !server.is_ascii() {
        let after = rest.strip_prefix(server)?;
        if after.is_empty() {
            return Some((server.len(), None));
        }
        let tool = after.strip_prefix('_')?;
        return Some((
            server.len(),
            (!tool.is_empty()).then_some((&rest[..server.len()], tool)),
        ));
    }
    let rest_bytes = rest.as_bytes();
    let server_bytes = server.as_bytes();
    if rest_bytes.len() < server_bytes.len() {
        return None;
    }
    let prefix_matches = rest_bytes[..server_bytes.len()]
        .iter()
        .zip(server_bytes.iter())
        .all(|(&a, &b)| a == b || (matches!(a, b'_' | b'-') && matches!(b, b'_' | b'-')));
    if !prefix_matches {
        return None;
    }
    if rest_bytes.len() == server_bytes.len() {
        return Some((server_bytes.len(), None));
    }
    if rest_bytes[server_bytes.len()] != b'_' {
        return None;
    }
    let tool = &rest[server_bytes.len() + 1..];
    Some((
        server_bytes.len(),
        (!tool.is_empty()).then_some((&rest[..server_bytes.len()], tool)),
    ))
}

/// Parses a mounted MCP tool name into `(server, tool)` for double-underscore
/// (`mcp__<server>__<tool>`) and single-underscore (`mcp_<server>_<tool>`) layouts using an
/// explicit list of known server names (longest match wins, preserving underscores inside both
/// server and tool names, and normalizing `-`/`_` across single-underscore server prefixes).
/// Generic client MCP meta-tools (`mcp_list`, `mcp_get`, `mcp_call`) return `None`.
pub fn parse_mcp_tool_namespace_with_servers<'a>(
    tool_name: &'a str,
    known_servers: &[&str],
) -> Option<(&'a str, &'a str)> {
    if let Some(rest) = tool_name.strip_prefix("mcp__") {
        let (server, tool) = rest.split_once("__")?;
        if server.is_empty() || tool.is_empty() {
            return None;
        }
        return Some((server, tool));
    }
    if matches!(tool_name, "mcp_list" | "mcp_get" | "mcp_call") {
        return None;
    }
    let rest = tool_name.strip_prefix("mcp_")?;
    let mut best_match: Option<(usize, Option<(&'a str, &'a str)>)> = None;
    for server in BUILTIN_SINGLE_UNDERSCORE_SERVERS
        .iter()
        .copied()
        .chain(known_servers.iter().copied())
    {
        if let Some((len, parsed)) = match_single_underscore_server(rest, server)
            && best_match.is_none_or(|(best_len, _)| len > best_len)
        {
            best_match = Some((len, parsed));
        }
    }
    if let Some((_, parsed)) = best_match {
        return parsed;
    }
    let (server, tool) = rest.split_once('_')?;
    if server.is_empty() || tool.is_empty() {
        return None;
    }
    Some((server, tool))
}

/// Parses a mounted MCP tool name into `(server, tool)` for double-underscore
/// (`mcp__<server>__<tool>`) and single-underscore (`mcp_<server>_<tool>`) layouts, excluding
/// generic client MCP meta-tools (`mcp_list`, `mcp_get`, `mcp_call`).
pub fn parse_mcp_tool_namespace(tool_name: &str) -> Option<(&str, &str)> {
    parse_mcp_tool_namespace_with_servers(tool_name, &[])
}

/// Returns true for subagent orchestration container tool names.
pub fn is_subagent_orchestration_tool(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "Agent" | "Task" | "create_team_task" | "subagent" | "spawn_agent" | "dispatch_agent"
    )
}

/// Recognizes control tools by name, including double- and single-underscore MCP prefixed forms
/// such as `mcp__local_mcp__molten_plane_list` and `mcp_molten_molten_session_sync`.
pub fn is_molten_control_tool(name: &str) -> bool {
    let base = name.rsplit("__").next().unwrap_or(name);
    if MOLTEN_CONTROL_TOOL_NAMES.contains(&base) {
        return true;
    }
    parse_mcp_tool_namespace(name)
        .is_some_and(|(_, tool)| MOLTEN_CONTROL_TOOL_NAMES.contains(&tool))
}

/// Loopback MCP server name for a plane: local_mcp_{id}.
pub fn local_mcp_server_name(id: &str) -> String {
    format!("local_mcp_{id}")
}

/// Returns tool arguments with the plane's params locked in; control tools pass through untouched.
/// _molten_plane is set only when inject_plane_key is true.
pub fn inject_plane_arguments(
    tool_name: &str,
    arguments: &Value,
    plane: &ExecutionPlaneSpec,
) -> Value {
    if is_molten_control_tool(tool_name) {
        return arguments.clone();
    }
    let mut object = arguments.as_object().cloned().unwrap_or_default();
    for (key, value) in &plane.params {
        if key.starts_with(MOLTEN_INTERNAL_PARAM_PREFIX) {
            continue;
        }
        object.insert(key.clone(), value.clone());
    }
    if plane.inject_plane_key {
        object.insert(
            MOLTEN_PLANE_ARG_KEY.to_string(),
            Value::String(plane.id.clone()),
        );
    } else {
        object.remove(MOLTEN_PLANE_ARG_KEY);
    }
    Value::Object(object)
}

/// Returns true when `tool_name` is a client-local execution tool that the bridge should hide
/// from the model-facing catalog while a separated execution plane is active.
///
/// Bridge built-ins, control-plane tools, mounted MCP tools, and interactive/planning/memory/
/// skill/orchestration tools are never classified as client-local execution tools. Explicit
/// `extra_disabled` names (trimmed) and bare names present in `remote_catalog_names` are
/// classified as execution tools, as are the standard local disk and shell tools.
pub fn is_client_local_exec_tool(
    tool_name: &str,
    remote_catalog_names: &[&str],
    extra_disabled: &[String],
) -> bool {
    if is_molten_control_tool(tool_name)
        || matches!(
            tool_name,
            "harness_control_plane" | "get_runtime_context" | "get_context_block" | "task_result"
        )
        || tool_name.starts_with("mcp__")
        || parse_mcp_tool_namespace(tool_name).is_some()
        || matches!(tool_name, "mcp_list" | "mcp_get" | "mcp_call")
        || is_subagent_orchestration_tool(tool_name)
        || matches!(
            tool_name,
            "AskUserQuestion"
                | "ExitPlanMode"
                | "EnterPlanMode"
                | "TodoWrite"
                | "TodoRead"
                | "GetMemory"
                | "SearchMemory"
                | "UpdateMemory"
                | "CreateGoal"
                | "GetGoal"
                | "UpdateGoal"
                | "Skill"
                | "WebSearch"
                | "WebFetch"
        )
    {
        return false;
    }
    if extra_disabled.iter().any(|tool| tool.trim() == tool_name) {
        return true;
    }
    if remote_catalog_names.contains(&tool_name) {
        return true;
    }
    matches!(
        tool_name,
        "Read"
            | "Write"
            | "Edit"
            | "MultiEdit"
            | "NotebookEdit"
            | "Bash"
            | "Glob"
            | "Grep"
            | "LS"
            | "SearchWorkspace"
            | "Monitor"
            | "TaskStop"
            | "BashOutput"
            | "KillShell"
            | "apply_patch"
            | "run_command"
            | "execute_command"
            | "read_file"
            | "write_file"
            | "edit_file"
            | "list_dir"
            | "list_directory"
            | "grep_search"
            | "find_by_name"
            | "EnterWorktree"
            | "ExitWorktree"
    )
}

/// Returns true when a raw tool `inputSchema` forbids undeclared properties
/// (`additionalProperties: false`) without declaring `_molten_plane` in `properties`.
pub fn schema_rejects_plane_key(schema: &Value) -> bool {
    let Some(object) = schema.as_object() else {
        return false;
    };
    if object.get("additionalProperties").and_then(Value::as_bool) != Some(false) {
        return false;
    }
    !object
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|props| props.contains_key(MOLTEN_PLANE_ARG_KEY))
}

/// Injects locked plane params while respecting strict tool schemas (`additionalProperties: false`)
/// that do not declare `_molten_plane`.
pub fn inject_plane_arguments_for_schema(
    tool_name: &str,
    arguments: &Value,
    plane: &ExecutionPlaneSpec,
    raw_input_schema: Option<&Value>,
) -> Value {
    if is_molten_control_tool(tool_name) {
        return arguments.clone();
    }
    if plane.inject_plane_key && raw_input_schema.is_some_and(schema_rejects_plane_key) {
        let mut strict_plane = plane.clone();
        strict_plane.inject_plane_key = false;
        return inject_plane_arguments(tool_name, arguments, &strict_plane);
    }
    inject_plane_arguments(tool_name, arguments, plane)
}

/// Copies a tool input schema without _molten_plane and the plane's locked params keys in properties/required;
/// control tool schemas pass through untouched.
pub fn strip_plane_keys_from_schema(
    tool_name: &str,
    schema: &Value,
    plane: &ExecutionPlaneSpec,
) -> Value {
    if is_molten_control_tool(tool_name) {
        return schema.clone();
    }
    let Some(object) = schema.as_object() else {
        return schema.clone();
    };
    let stripped = |key: &str| key == MOLTEN_PLANE_ARG_KEY || plane.params.contains_key(key);
    let mut out = object.clone();
    if let Some(properties) = out.get_mut("properties").and_then(Value::as_object_mut) {
        properties.retain(|key, _| !stripped(key));
    }
    if let Some(required) = out.get_mut("required").and_then(Value::as_array_mut) {
        required.retain(|item| item.as_str().map(|key| !stripped(key)).unwrap_or(true));
    }
    Value::Object(out)
}

fn check_allowed(id: &str, allowed_planes: Option<&[String]>) -> Result<(), PlaneResolveError> {
    if let Some(allowed) = allowed_planes
        && !allowed.iter().any(|candidate| candidate.trim() == id)
    {
        return Err(PlaneResolveError::ForbiddenPlane(id.to_string()));
    }
    Ok(())
}

/// Resolves plane ids against templates, validating id syntax and allowed_planes.
pub fn resolve_plane_ids(
    ids: &[String],
    templates: &[ExecutionPlaneSpec],
    allowed_planes: Option<&[String]>,
) -> Result<Vec<ExecutionPlaneSpec>, PlaneResolveError> {
    let mut out: Vec<ExecutionPlaneSpec> = Vec::new();
    for raw in ids {
        let id = raw.trim();
        if id.is_empty() {
            continue;
        }
        if !is_valid_plane_id(id) {
            return Err(PlaneResolveError::InvalidPlaneId(id.to_string()));
        }
        check_allowed(id, allowed_planes)?;
        if out.iter().any(|spec| spec.id == id) {
            continue;
        }
        let spec = templates
            .iter()
            .find(|spec| spec.id == id)
            .ok_or_else(|| PlaneResolveError::UnknownPlane(id.to_string()))?;
        out.push(spec.clone());
    }
    Ok(out)
}

/// Validates inline plane specs and drops later duplicates by id.
pub fn validate_plane_specs(
    planes: Vec<ExecutionPlaneSpec>,
    allowed_planes: Option<&[String]>,
) -> Result<Vec<ExecutionPlaneSpec>, PlaneResolveError> {
    let mut out: Vec<ExecutionPlaneSpec> = Vec::new();
    for plane in planes {
        if !is_valid_plane_id(&plane.id) {
            return Err(PlaneResolveError::InvalidPlaneId(plane.id));
        }
        check_allowed(&plane.id, allowed_planes)?;
        if out.iter().any(|seen| seen.id == plane.id) {
            continue;
        }
        out.push(plane);
    }
    Ok(out)
}

/// Returns true when `url` (trimmed) is an `http://` or `https://` URL with a non-empty host
/// part and no whitespace or control characters.
pub fn is_valid_http_mcp_url(url: &str) -> bool {
    let trimmed = url.trim();
    let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return false;
    };
    if rest.is_empty() || rest.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    !host.is_empty()
}

/// Parsed target of an `ssh://` execution plane endpoint used for on-demand cold wake-up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SshPlaneTarget {
    pub destination: String,
    pub port: Option<u16>,
    pub workspace: Option<String>,
    pub harness: Option<String>,
    pub molten_bin: Option<String>,
    pub remote_cmd: Option<String>,
}

fn decode_percent_encoded_utf8(raw: &str, label: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    if !bytes.contains(&b'%') {
        if raw.chars().any(char::is_control) {
            return Err(format!("{label} contains control characters"));
        }
        return Ok(raw.to_string());
    }
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let Some(pair) = bytes.get(index + 1..index + 3) else {
                return Err(format!("invalid percent-encoding in {label}: {raw:?}"));
            };
            let decoded = hex::decode(pair)
                .map_err(|_| format!("invalid percent-encoding in {label}: {raw:?}"))?;
            out.extend_from_slice(&decoded);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    let text = String::from_utf8(out)
        .map_err(|_| format!("percent-decoded {label} is not valid UTF-8: {raw:?}"))?;
    if text.chars().any(char::is_control) {
        return Err(format!("{label} contains control characters"));
    }
    Ok(text)
}

fn validate_query_percent_and_utf8(query: &str, label: &str) -> Result<(), String> {
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = match pair.split_once('=') {
            Some((key, value)) => (key, value),
            None => (pair, ""),
        };
        let _ = decode_percent_encoded_utf8(raw_key, label)?;
        let _ = decode_percent_encoded_utf8(raw_value, label)?;
    }
    Ok(())
}

fn is_valid_ssh_destination_part(part: &str) -> bool {
    !part.is_empty()
        && !part.starts_with('-')
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Parses `ssh://[user@]host[:port][/workspace_path][?harness=...&bin=...&cmd=...]` via
/// `url::Url` (RFC-3986) into an [`SshPlaneTarget`], decoding `%XX` escapes in the path and query
/// values.
///
/// Rejects empty hosts, whitespace or control characters, passwords, fragments, destinations
/// starting with `-` (ssh option injection), malformed hosts, invalid `%XX` sequences, non-UTF-8
/// escapes, and ports that are empty, zero, or non-numeric. A path of `/` yields no workspace;
/// paths beginning with `~/` stay relative to the remote home directory.
pub fn parse_ssh_plane_url(url: &str) -> Result<SshPlaneTarget, String> {
    let trimmed = url.trim();
    let Some(rest) = trimmed.strip_prefix("ssh://") else {
        return Err(format!(
            "execution plane ssh url must start with ssh://: {trimmed:?}"
        ));
    };
    if trimmed.chars().any(char::is_whitespace) || trimmed.chars().any(char::is_control) {
        return Err(format!(
            "ssh plane url contains whitespace or control characters: {trimmed:?}"
        ));
    }
    let raw_authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if raw_authority.is_empty() {
        return Err("ssh plane url is missing a destination host".to_string());
    }
    if raw_authority.ends_with(':') {
        return Err("ssh plane url has an invalid port: \"\"".to_string());
    }
    if let Some((raw_user, raw_host_port)) = raw_authority.split_once('@') {
        if raw_user.is_empty() {
            return Err("invalid ssh user in plane url: \"\"".to_string());
        }
        if raw_host_port.contains('@') {
            return Err(format!(
                "ssh plane url destination is malformed: {raw_authority:?}"
            ));
        }
        if raw_user.contains(':') {
            return Err("ssh plane url must not contain a password".to_string());
        }
    }

    let parsed =
        Url::parse(trimmed).map_err(|err| format!("invalid ssh plane url {trimmed:?}: {err}"))?;
    if parsed.fragment().is_some() {
        return Err("ssh plane url must not contain a fragment".to_string());
    }
    let port = match parsed.port() {
        Some(0) => return Err("ssh plane url port must not be zero".to_string()),
        other => other,
    };
    let user = (!parsed.username().is_empty()).then_some(parsed.username());
    if let Some(user) = user
        && !is_valid_ssh_destination_part(user)
    {
        return Err(format!("invalid ssh user in plane url: {user:?}"));
    }
    let Some(host) = parsed.host_str() else {
        return Err("ssh plane url is missing a destination host".to_string());
    };
    if !is_valid_ssh_destination_part(host) {
        return Err(format!("invalid ssh destination host: {host:?}"));
    }
    let destination = match user {
        Some(user) => format!("{user}@{host}"),
        None => host.to_string(),
    };

    let workspace = if parsed.path().is_empty() {
        None
    } else {
        let decoded = decode_percent_encoded_utf8(parsed.path(), "ssh plane url workspace path")?;
        let candidate = if decoded == "/~" {
            "~".to_string()
        } else if let Some(home_rel) = decoded.strip_prefix("/~/") {
            format!("~/{home_rel}")
        } else {
            let trimmed_slashes = decoded.trim_start_matches('/');
            if trimmed_slashes.is_empty() {
                String::new()
            } else {
                format!("/{trimmed_slashes}")
            }
        };
        if candidate.is_empty() {
            None
        } else {
            Some(candidate)
        }
    };

    let mut target = SshPlaneTarget {
        destination,
        port,
        workspace,
        harness: None,
        molten_bin: None,
        remote_cmd: None,
    };
    if let Some(raw_query) = parsed.query() {
        validate_query_percent_and_utf8(raw_query, "ssh plane url query parameters")?;
        for (key, value) in parsed.query_pairs() {
            let trimmed = value.trim();
            let value = (!trimmed.is_empty()).then(|| trimmed.to_string());
            match key.as_ref() {
                "harness" => target.harness = value,
                "bin" => target.molten_bin = value,
                "cmd" => target.remote_cmd = value,
                _ => {}
            }
        }
    }
    Ok(target)
}

/// Parsed target of a `harness://` local cold execution plane endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalColdHarnessTarget {
    pub harness_kind: String,
    pub workspace_dir: Option<PathBuf>,
}

/// Self-describing deployment blueprint explaining how a harness family serves as control
/// endpoint, reasoning slot, and execution plane behind the unified Molten MCP bus.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleAdapterBlueprint {
    pub harness_family: String,
    pub control_endpoint_setup: Vec<String>,
    pub reasoning_slot_disable_flags: Vec<String>,
    pub execution_plane_url_template: String,
    pub unified_mcp_bus_entry: String,
}

fn is_supported_local_harness_kind(kind: &str) -> bool {
    matches!(
        kind,
        "qoder" | "qodercli" | "claude" | "claude-code" | "dsh" | "deepseek-harness"
    )
}

fn normalize_local_harness_workspace(raw: &str) -> Result<Option<PathBuf>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let candidate = if trimmed == "~" || trimmed.starts_with("~/") {
        trimmed.to_string()
    } else if trimmed.starts_with('/') {
        let trimmed_slashes = trimmed.trim_start_matches('/');
        if trimmed_slashes.is_empty() {
            return Ok(None);
        }
        format!("/{trimmed_slashes}")
    } else {
        return Err(format!(
            "local harness plane url workspace path must be absolute or home-relative: {raw:?}"
        ));
    };
    Ok(normalize_workspace_path(&candidate).map(PathBuf::from))
}

/// Parses `harness://<kind>[/<workspace>][?cwd=<path>|workspace=<path>]` via `url::Url`
/// (RFC-3986) into a local cold harness target. Returns `Ok(None)` when `endpoint_url` (trimmed)
/// does not start with `harness://`.
///
/// Rejects whitespace or control characters, fragments, userinfo, ports, unsupported harness
/// kinds, invalid `%XX` sequences, non-UTF-8 escapes, and relative workspace paths (only `/`
/// absolute paths and `~` / `~/...` home-relative paths are accepted). Precedence is
/// `cwd` > `workspace` > URL `path()`.
pub fn parse_local_harness_plane_url(
    endpoint_url: &str,
) -> Result<Option<LocalColdHarnessTarget>, String> {
    let trimmed = endpoint_url.trim();
    let Some(rest) = trimmed.strip_prefix("harness://") else {
        return Ok(None);
    };
    if trimmed.chars().any(char::is_whitespace) || trimmed.chars().any(char::is_control) {
        return Err(format!(
            "local harness plane url contains whitespace or control characters: {trimmed:?}"
        ));
    }
    let raw_authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if raw_authority.contains('@') {
        return Err("local harness plane url must not contain userinfo".to_string());
    }
    if raw_authority.contains(':') {
        return Err("local harness plane url must not contain a port".to_string());
    }
    let parsed = Url::parse(trimmed)
        .map_err(|err| format!("invalid local harness plane url {trimmed:?}: {err}"))?;
    if parsed.fragment().is_some() {
        return Err("local harness plane url must not contain a fragment".to_string());
    }
    let Some(raw_kind) = parsed.host_str() else {
        return Err("local harness plane url is missing a harness kind".to_string());
    };
    let harness_kind = raw_kind.to_ascii_lowercase();
    if !is_supported_local_harness_kind(&harness_kind) {
        return Err(format!(
            "unsupported local harness kind in plane url: {raw_kind:?}"
        ));
    }

    let path_workspace = if parsed.path().is_empty() {
        None
    } else {
        let decoded =
            decode_percent_encoded_utf8(parsed.path(), "local harness plane url workspace path")?;
        let candidate = if decoded == "/~" {
            "~".to_string()
        } else if let Some(home_rel) = decoded.strip_prefix("/~/") {
            format!("~/{home_rel}")
        } else {
            decoded
        };
        normalize_local_harness_workspace(&candidate)?
    };

    let mut query_cwd: Option<PathBuf> = None;
    let mut query_workspace: Option<PathBuf> = None;
    if let Some(raw_query) = parsed.query() {
        validate_query_percent_and_utf8(raw_query, "local harness plane url query parameters")?;
        for (key, value) in parsed.query_pairs() {
            match key.as_ref() {
                "cwd" => {
                    if let Some(path) = normalize_local_harness_workspace(&value)? {
                        query_cwd = Some(path);
                    }
                }
                "workspace" => {
                    if let Some(path) = normalize_local_harness_workspace(&value)? {
                        query_workspace = Some(path);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(Some(LocalColdHarnessTarget {
        harness_kind,
        workspace_dir: query_cwd.or(query_workspace).or(path_workspace),
    }))
}

fn url_query_workspace_hint(parsed: &Url) -> Option<String> {
    let mut cwd: Option<String> = None;
    let mut workspace: Option<String> = None;
    for (key, value) in parsed.query_pairs() {
        if key != "cwd" && key != "workspace" {
            continue;
        }
        let trimmed = value.trim();
        if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
            continue;
        }
        if key == "cwd" {
            cwd = Some(trimmed.to_string());
        } else {
            workspace = Some(trimmed.to_string());
        }
    }
    cwd.or(workspace)
}

/// Extracts the target workspace path hint from an execution plane endpoint URL.
///
/// Prefers `?cwd=` over `?workspace=`, normalizes `harness://<kind>/<path>` through
/// [`parse_local_harness_plane_url`], validates `ssh://` endpoints through
/// [`parse_ssh_plane_url`] before falling back to their remote path, parses HTTP(S) query strings
/// via `url::Url`, and returns `None` for plain HTTP(S) endpoints without a workspace query
/// parameter or unsupported schemes.
pub fn endpoint_workspace_hint(endpoint_url: &str) -> Option<String> {
    let trimmed = endpoint_url.trim();
    if trimmed.is_empty() {
        return None;
    }
    let without_fragment = trimmed.split_once('#').map_or(trimmed, |(left, _)| left);
    if without_fragment.starts_with("harness://") {
        return parse_local_harness_plane_url(without_fragment)
            .ok()
            .flatten()
            .and_then(|target| target.workspace_dir)
            .map(|path| path.to_string_lossy().into_owned());
    }
    if without_fragment.starts_with("ssh://") {
        let target = parse_ssh_plane_url(without_fragment).ok()?;
        let parsed = Url::parse(without_fragment).ok()?;
        return url_query_workspace_hint(&parsed).or(target.workspace);
    }
    let parsed = Url::parse(without_fragment).ok()?;
    if matches!(parsed.scheme(), "http" | "https") {
        if let Some(raw_query) = parsed.query() {
            validate_query_percent_and_utf8(raw_query, "endpoint url query parameters").ok()?;
        }
        return url_query_workspace_hint(&parsed);
    }
    None
}

/// Returns self-describing role-adapter deployment blueprints for the `qoder`, `dsh`, and
/// `claude-code` harness families.
pub fn role_adapter_blueprints() -> Vec<RoleAdapterBlueprint> {
    const UNIFIED_BUS_ENTRY: &str = "molten mcp (POST /v1/mcp)";
    vec![
        RoleAdapterBlueprint {
            harness_family: "qoder".to_string(),
            control_endpoint_setup: vec![
                "molten connect qoder".to_string(),
                "Mount the unified MCP bus once via stdio command `molten mcp` or HTTP `POST /v1/mcp`.".to_string(),
                "Attach local or remote execution planes dynamically via `molten_plane_upsert` using `harness://qoder/<abs_workdir>` or `ssh://<user@host>/<abs_workdir>`.".to_string(),
            ],
            reasoning_slot_disable_flags: vec![
                "mcp_only = true".to_string(),
                ".agents/hooks.json".to_string(),
                "molten hook-gate".to_string(),
            ],
            execution_plane_url_template: "harness://qoder/<abs_workdir>".to_string(),
            unified_mcp_bus_entry: UNIFIED_BUS_ENTRY.to_string(),
        },
        RoleAdapterBlueprint {
            harness_family: "dsh".to_string(),
            control_endpoint_setup: vec![
                "molten connect dsh".to_string(),
                "Mount the unified MCP bus once via stdio command `molten mcp` or HTTP `POST /v1/mcp`.".to_string(),
                "Attach local or remote execution planes dynamically via `molten_plane_upsert` using `harness://dsh/<abs_workdir>` or `ssh://<user@host>/<abs_workdir>`.".to_string(),
            ],
            reasoning_slot_disable_flags: vec![
                "--profile acp".to_string(),
                "--patch <state-dir>/dsh-molten.patch.yml".to_string(),
                "mcp_only = true".to_string(),
            ],
            execution_plane_url_template: "harness://dsh/<abs_workdir>".to_string(),
            unified_mcp_bus_entry: UNIFIED_BUS_ENTRY.to_string(),
        },
        RoleAdapterBlueprint {
            harness_family: "claude-code".to_string(),
            control_endpoint_setup: vec![
                "molten connect claude-code".to_string(),
                "Mount the unified MCP bus once via stdio command `molten mcp` or HTTP `POST /v1/mcp`.".to_string(),
                "Attach local or remote execution planes dynamically via `molten_plane_upsert` using `harness://claude-code/<abs_workdir>` or `ssh://<user@host>/<abs_workdir>`.".to_string(),
            ],
            reasoning_slot_disable_flags: vec![
                "--tools \"\"".to_string(),
                "--strict-mcp-config".to_string(),
                "--mcp-config <loopback.json>".to_string(),
            ],
            execution_plane_url_template: "harness://claude-code/<abs_workdir>".to_string(),
            unified_mcp_bus_entry: UNIFIED_BUS_ENTRY.to_string(),
        },
    ]
}

/// Returns true when `url` is a valid execution-plane MCP endpoint: an `http(s)://` URL, a valid
/// `ssh://` cold-wake target, or a valid `harness://` local cold harness target.
pub fn is_valid_plane_mcp_url(url: &str) -> bool {
    is_valid_http_mcp_url(url)
        || parse_ssh_plane_url(url).is_ok()
        || matches!(parse_local_harness_plane_url(url), Ok(Some(_)))
}

fn trimmed_non_empty(value: Option<&str>) -> Option<String> {
    let trimmed = value?.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Validates remote plane endpoint bindings: trims ids, urls and credential fields, checks id
/// and url syntax, and keeps only the first occurrence of each plane id in input order.
pub fn validate_plane_endpoints(
    endpoints: Vec<PlaneEndpointSpec>,
) -> Result<Vec<PlaneEndpointSpec>, PlaneResolveError> {
    let mut out: Vec<PlaneEndpointSpec> = Vec::new();
    for endpoint in endpoints {
        let plane_id = endpoint.plane_id.trim().to_string();
        let mcp_url = endpoint.mcp_url.trim().to_string();
        if !is_valid_plane_id(&plane_id) {
            return Err(PlaneResolveError::InvalidPlaneId(plane_id));
        }
        if !is_valid_plane_mcp_url(&mcp_url) {
            return Err(PlaneResolveError::InvalidHeader(format!(
                "invalid mcp_url for plane {plane_id}: {mcp_url}"
            )));
        }
        if out.iter().any(|seen| seen.plane_id == plane_id) {
            continue;
        }
        out.push(PlaneEndpointSpec {
            plane_id,
            mcp_url,
            auth_env: trimmed_non_empty(endpoint.auth_env.as_deref()),
            token: trimmed_non_empty(endpoint.token.as_deref()),
            ssh_key: trimmed_non_empty(endpoint.ssh_key.as_deref()),
            ssh_auth: endpoint.ssh_auth,
        });
    }
    Ok(out)
}

/// Resolves the bearer token for a remote plane endpoint: an explicit non-empty token wins,
/// otherwise the trimmed value of the environment variable named by `auth_env`.
pub fn resolve_plane_endpoint_token(endpoint: &PlaneEndpointSpec) -> Option<String> {
    if let Some(token) = trimmed_non_empty(endpoint.token.as_deref()) {
        return Some(token);
    }
    let env_key = trimmed_non_empty(endpoint.auth_env.as_deref())?;
    let value = std::env::var(env_key).ok()?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.to_string())
}

/// Resolves the request plane set: x-molten-planes-json wins over x-molten-planes; without either header
/// the backend's default_planes apply.
pub fn resolve_session_planes(
    header_planes: Option<&str>,
    header_planes_json: Option<&str>,
    templates: &[ExecutionPlaneSpec],
    allowed_planes: Option<&[String]>,
    default_planes: Option<&[String]>,
) -> Result<Vec<ExecutionPlaneSpec>, PlaneResolveError> {
    if let Some(raw) = header_planes_json
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        let parsed: Vec<ExecutionPlaneSpec> = serde_json::from_str(raw).map_err(|err| {
            PlaneResolveError::InvalidHeader(format!("{MOLTEN_PLANES_JSON_HEADER}: {err}"))
        })?;
        return validate_plane_specs(parsed, allowed_planes);
    }
    if let Some(raw) = header_planes.map(str::trim).filter(|raw| !raw.is_empty()) {
        let ids: Vec<String> = raw
            .split(',')
            .map(|id| id.trim().to_string())
            .filter(|id| !id.is_empty())
            .collect();
        return resolve_plane_ids(&ids, templates, allowed_planes);
    }
    match default_planes {
        Some(ids) => resolve_plane_ids(ids, templates, allowed_planes),
        None => Ok(Vec::new()),
    }
}

/// Normalizes a workspace path for directory-boundary matching: trims outer whitespace,
/// rejects empty or control-character input, unifies separators to `/`, collapses repeated
/// `/`, and strips trailing `/` except for filesystem roots such as `/` or `C:/`.
pub fn normalize_workspace_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return None;
    }
    let replaced = trimmed.replace('\\', "/");
    let mut normalized = String::with_capacity(replaced.len());
    let mut prev_slash = false;
    for ch in replaced.chars() {
        if ch == '/' {
            if prev_slash {
                continue;
            }
            prev_slash = true;
        } else {
            prev_slash = false;
        }
        normalized.push(ch);
    }
    let bytes = normalized.as_bytes();
    let is_root = normalized == "/";
    let is_drive_root =
        bytes.len() == 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && bytes[2] == b'/';
    if !is_root && !is_drive_root {
        while normalized.len() > 1 && normalized.ends_with('/') {
            normalized.pop();
        }
    }
    Some(normalized)
}

/// Finds the longest normalized workspace binding whose path matches `workspace` on a
/// directory-segment boundary; returns `(normalized_prefix, plane_id)`.
pub fn match_workspace_plane(
    workspace: &str,
    bindings: &BTreeMap<String, String>,
) -> Option<(String, String)> {
    let norm_ws = normalize_workspace_path(workspace)?;
    let mut best: Option<(String, String)> = None;
    for (raw_prefix, plane_id) in bindings {
        let Some(norm_prefix) = normalize_workspace_path(raw_prefix) else {
            continue;
        };
        let matched = if norm_prefix == "/" {
            norm_ws.starts_with('/')
        } else if norm_prefix.ends_with('/') {
            norm_ws.starts_with(&norm_prefix)
        } else {
            norm_ws == norm_prefix || norm_ws.starts_with(&format!("{norm_prefix}/"))
        };
        if !matched {
            continue;
        }
        let longer = best
            .as_ref()
            .map(|(prefix, _)| norm_prefix.len() > prefix.len())
            .unwrap_or(true);
        if longer {
            best = Some((norm_prefix, plane_id.trim().to_string()));
        }
    }
    best
}

fn base_plane_spec(id: &str) -> ExecutionPlaneSpec {
    ExecutionPlaneSpec {
        id: id.to_string(),
        description: String::new(),
        params: Map::new(),
        inject_plane_key: true,
    }
}

fn plane_from_templates_or_base(id: &str, templates: &[ExecutionPlaneSpec]) -> ExecutionPlaneSpec {
    templates
        .iter()
        .find(|spec| spec.id == id)
        .cloned()
        .unwrap_or_else(|| base_plane_spec(id))
}

/// Resolves the target execution plane for one request.
///
/// Priority order: single-request header override (`x-molten-planes-json` over
/// `x-molten-planes`), explicit session binding, workspace longest-prefix binding,
/// global default plane, and finally client fallback (no plane).
pub fn resolve_target_plane(
    header_planes: Option<&str>,
    header_planes_json: Option<&str>,
    session_bound: Option<&[ExecutionPlaneSpec]>,
    workspace: Option<&str>,
    workspace_bindings: &BTreeMap<String, String>,
    default_plane_id: Option<&str>,
    templates: &[ExecutionPlaneSpec],
) -> Result<ResolvedPlaneTarget, PlaneResolveError> {
    if let Some(raw) = header_planes_json
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        let parsed: Vec<ExecutionPlaneSpec> = serde_json::from_str(raw).map_err(|err| {
            PlaneResolveError::InvalidHeader(format!("{MOLTEN_PLANES_JSON_HEADER}: {err}"))
        })?;
        let validated = validate_plane_specs(parsed, None)?;
        return Ok(ResolvedPlaneTarget {
            plane: validated.into_iter().next(),
            source: PlaneRouteSource::HeaderOverride,
            matched_workspace: None,
        });
    }
    if let Some(raw) = header_planes.map(str::trim).filter(|raw| !raw.is_empty()) {
        let ids: Vec<String> = raw
            .split(',')
            .map(|id| id.trim().to_string())
            .filter(|id| !id.is_empty())
            .collect();
        if let Some(first) = ids.first() {
            for id in &ids {
                if !is_valid_plane_id(id) {
                    return Err(PlaneResolveError::InvalidPlaneId(id.clone()));
                }
            }
            let spec =
                if let Some(template) = templates.iter().find(|spec| spec.id == first.as_str()) {
                    template.clone()
                } else if first == "local" {
                    base_plane_spec(first)
                } else {
                    return Err(PlaneResolveError::UnknownPlane(first.clone()));
                };
            return Ok(ResolvedPlaneTarget {
                plane: Some(spec),
                source: PlaneRouteSource::HeaderOverride,
                matched_workspace: None,
            });
        }
    }
    if let Some(list) = session_bound.filter(|list| !list.is_empty()) {
        let spec = &list[0];
        if !is_valid_plane_id(&spec.id) {
            return Err(PlaneResolveError::InvalidPlaneId(spec.id.clone()));
        }
        let resolved = if spec.params.is_empty() {
            templates
                .iter()
                .find(|template| template.id == spec.id)
                .cloned()
                .unwrap_or_else(|| spec.clone())
        } else {
            spec.clone()
        };
        return Ok(ResolvedPlaneTarget {
            plane: Some(resolved),
            source: PlaneRouteSource::SessionBinding,
            matched_workspace: None,
        });
    }
    if let Some(ws) = workspace.filter(|ws| !ws.trim().is_empty())
        && let Some((matched_ws, plane_id)) = match_workspace_plane(ws, workspace_bindings)
    {
        if !is_valid_plane_id(&plane_id) {
            return Err(PlaneResolveError::InvalidPlaneId(plane_id));
        }
        let spec = plane_from_templates_or_base(&plane_id, templates);
        return Ok(ResolvedPlaneTarget {
            plane: Some(spec),
            source: PlaneRouteSource::WorkspaceBinding,
            matched_workspace: Some(matched_ws),
        });
    }
    if let Some(dp) = default_plane_id.map(str::trim).filter(|dp| !dp.is_empty()) {
        if !is_valid_plane_id(dp) {
            return Err(PlaneResolveError::InvalidPlaneId(dp.to_string()));
        }
        let spec = plane_from_templates_or_base(dp, templates);
        return Ok(ResolvedPlaneTarget {
            plane: Some(spec),
            source: PlaneRouteSource::GlobalDefault,
            matched_workspace: None,
        });
    }
    Ok(ResolvedPlaneTarget {
        plane: None,
        source: PlaneRouteSource::ClientFallback,
        matched_workspace: None,
    })
}

/// Order-independent 16-hex SHA-256 digest of a plane set.
pub fn planes_fingerprint(planes: &[ExecutionPlaneSpec]) -> String {
    let mut canonical: Vec<String> = planes.iter().map(canonical_plane_json).collect();
    canonical.sort();
    canonical.dedup();
    let mut hasher = Sha256::new();
    for item in &canonical {
        hasher.update(item.as_bytes());
        hasher.update(b"\n");
    }
    let digest = hex::encode(hasher.finalize());
    digest[..16].to_string()
}

fn canonical_plane_json(plane: &ExecutionPlaneSpec) -> String {
    let value = serde_json::json!({
        "id": plane.id,
        "description": plane.description,
        "params": plane.params,
        "injectPlaneKey": plane.inject_plane_key,
    });
    let mut out = String::new();
    write_canonical_json(&value, &mut out);
    out
}

fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            keys.sort_unstable();
            out.push('{');
            for (idx, key) in keys.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String((*key).to_string()).to_string());
                out.push(':');
                if let Some(item) = map.get(*key) {
                    write_canonical_json(item, out);
                }
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PlaneBindingsFile {
    #[serde(default)]
    templates: Vec<ExecutionPlaneSpec>,
    #[serde(default)]
    sessions: BTreeMap<String, Vec<ExecutionPlaneSpec>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    workspaces: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_plane: Option<String>,
}

const DEFAULT_PLANE_META_KEY: &str = "default_plane";

fn load_plane_router_state(db: &crate::store::StateDb) -> Result<PlaneBindingsFile, String> {
    let raw_templates = db
        .load_plane_templates_json()
        .map_err(|err| format!("failed to load plane_templates: {err}"))?;
    let raw_sessions = db
        .load_plane_session_bindings_json()
        .map_err(|err| format!("failed to load plane_session_bindings: {err}"))?;
    let workspaces = db
        .load_workspace_planes()
        .map_err(|err| format!("failed to load workspace_planes: {err}"))?;
    let default_plane = db
        .get_plane_router_meta(DEFAULT_PLANE_META_KEY)
        .map_err(|err| format!("failed to load plane_router_meta: {err}"))?;

    if raw_templates.is_empty()
        && raw_sessions.is_empty()
        && workspaces.is_empty()
        && default_plane.is_none()
    {
        let legacy_row = db
            .with_conn(|conn| {
                let exists = conn
                    .query_row(
                        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'plane_router_ledger'",
                        [],
                        |_| Ok(true),
                    )
                    .optional()?
                    .unwrap_or(false);
                if !exists {
                    return Ok(None);
                }
                conn.query_row(
                    "SELECT state_json FROM plane_router_ledger WHERE singleton_id = 1",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map(Some)
            })
            .map_err(|err| format!("failed to load plane_router_ledger: {err}"))?;

        if let Some(Some(raw)) = legacy_row {
            let parsed = serde_json::from_str::<PlaneBindingsFile>(&raw)
                .map_err(|err| format!("corrupted plane_router_ledger state_json: {err}"))?;
            let mut templates_json = BTreeMap::new();
            let mut deduped_templates = BTreeMap::new();
            for spec in parsed.templates {
                let spec_json = serde_json::to_string(&spec).map_err(|err| {
                    format!("failed to serialize legacy template {}: {err}", spec.id)
                })?;
                templates_json.insert(spec.id.clone(), spec_json);
                deduped_templates.insert(spec.id.clone(), spec);
            }
            let mut sessions_json = BTreeMap::new();
            for (session_id, specs) in &parsed.sessions {
                let specs_json = serde_json::to_string(specs).map_err(|err| {
                    format!("failed to serialize legacy session {session_id}: {err}")
                })?;
                sessions_json.insert(session_id.clone(), specs_json);
            }
            db.import_plane_router_state(
                &templates_json,
                &sessions_json,
                &parsed.workspaces,
                parsed.default_plane.as_deref(),
            )
            .map_err(|err| format!("failed to migrate plane_router_ledger: {err}"))?;
            db.with_conn(|conn| conn.execute_batch("DROP TABLE IF EXISTS plane_router_ledger;"))
                .map_err(|err| format!("failed to drop plane_router_ledger: {err}"))?;
            return Ok(PlaneBindingsFile {
                templates: deduped_templates.into_values().collect(),
                sessions: parsed.sessions,
                workspaces: parsed.workspaces,
                default_plane: parsed.default_plane,
            });
        }
        return Ok(PlaneBindingsFile::default());
    }

    let mut templates = Vec::with_capacity(raw_templates.len());
    for (plane_id, spec_json) in raw_templates {
        let spec = serde_json::from_str::<ExecutionPlaneSpec>(&spec_json)
            .map_err(|err| format!("corrupted plane_templates spec_json for {plane_id}: {err}"))?;
        templates.push(spec);
    }
    let mut sessions = BTreeMap::new();
    for (session_id, specs_json) in raw_sessions {
        let specs =
            serde_json::from_str::<Vec<ExecutionPlaneSpec>>(&specs_json).map_err(|err| {
                format!("corrupted plane_session_bindings specs_json for {session_id}: {err}")
            })?;
        sessions.insert(session_id, specs);
    }
    Ok(PlaneBindingsFile {
        templates,
        sessions,
        workspaces,
        default_plane,
    })
}

/// Persistent ledger of dynamic plane templates, session bindings, workspace
/// bindings, and default plane stored in normalized tables inside `state.db`.
#[derive(Debug)]
pub struct SessionPlaneBindings {
    db: Result<Arc<crate::store::StateDb>, String>,
    state: Mutex<PlaneBindingsFile>,
}

impl SessionPlaneBindings {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        let (db, state) = match crate::store::StateDb::open(dir.as_ref()) {
            Ok(db) => match load_plane_router_state(&db) {
                Ok(parsed) => (Ok(db), parsed),
                Err(err) => (Err(err), PlaneBindingsFile::default()),
            },
            Err(err) => (Err(err.to_string()), PlaneBindingsFile::default()),
        };
        Self {
            db,
            state: Mutex::new(state),
        }
    }

    pub fn upsert_template(&self, spec: &ExecutionPlaneSpec) -> io::Result<()> {
        let mut guard = self.lock()?;
        let db = self.db()?;
        let spec_json = serde_json::to_string(spec)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        db.upsert_plane_template_json(&spec.id, &spec_json)?;
        match guard.templates.iter_mut().find(|item| item.id == spec.id) {
            Some(slot) => *slot = spec.clone(),
            None => guard.templates.push(spec.clone()),
        }
        Ok(())
    }

    pub fn delete_template(&self, id: &str) -> io::Result<bool> {
        let mut guard = self.lock()?;
        if !guard.templates.iter().any(|item| item.id == id) {
            return Ok(false);
        }
        self.db()?.delete_plane_template(id)?;
        guard.templates.retain(|item| item.id != id);
        Ok(true)
    }

    pub fn templates(&self) -> Vec<ExecutionPlaneSpec> {
        let Ok(guard) = self.state.lock() else {
            return Vec::new();
        };
        let mut list = guard.templates.clone();
        list.sort_by(|a, b| a.id.cmp(&b.id));
        list
    }

    pub fn template(&self, id: &str) -> Option<ExecutionPlaneSpec> {
        let guard = self.state.lock().ok()?;
        guard.templates.iter().find(|item| item.id == id).cloned()
    }

    pub fn set_session_binding(
        &self,
        session_id: &str,
        planes: &[ExecutionPlaneSpec],
    ) -> io::Result<()> {
        let mut guard = self.lock()?;
        let db = self.db()?;
        let specs_json = serde_json::to_string(planes)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        db.upsert_plane_session_binding_json(session_id, &specs_json)?;
        guard
            .sessions
            .insert(session_id.to_string(), planes.to_vec());
        Ok(())
    }

    pub fn session_binding(&self, session_id: &str) -> Option<Vec<ExecutionPlaneSpec>> {
        let guard = self.state.lock().ok()?;
        guard.sessions.get(session_id).cloned()
    }

    pub fn clear_session_binding(&self, session_id: &str) -> io::Result<bool> {
        let mut guard = self.lock()?;
        if !guard.sessions.contains_key(session_id) {
            return Ok(false);
        }
        self.db()?.delete_plane_session_binding(session_id)?;
        guard.sessions.remove(session_id);
        Ok(true)
    }

    pub fn session_bindings(&self) -> Vec<(String, Vec<ExecutionPlaneSpec>)> {
        let Ok(guard) = self.state.lock() else {
            return Vec::new();
        };
        guard
            .sessions
            .iter()
            .map(|(session_id, planes)| (session_id.clone(), planes.clone()))
            .collect()
    }

    pub fn workspace_bindings(&self) -> BTreeMap<String, String> {
        let Ok(guard) = self.state.lock() else {
            return BTreeMap::new();
        };
        guard.workspaces.clone()
    }

    pub fn workspace_binding_list(&self) -> Vec<WorkspacePlaneBinding> {
        let Ok(guard) = self.state.lock() else {
            return Vec::new();
        };
        guard
            .workspaces
            .iter()
            .map(|(workspace, plane_id)| WorkspacePlaneBinding {
                workspace: workspace.clone(),
                plane_id: plane_id.clone(),
            })
            .collect()
    }

    pub fn set_workspace_binding(
        &self,
        workspace: &str,
        plane_id: &str,
    ) -> io::Result<WorkspacePlaneBinding> {
        let Some(normalized) = normalize_workspace_path(workspace) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "workspace path is empty or contains control characters",
            ));
        };
        let plane = plane_id.trim();
        if !is_valid_plane_id(plane) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid execution plane id: {plane}"),
            ));
        }
        let mut guard = self.lock()?;
        self.db()?.upsert_workspace_plane(&normalized, plane)?;
        guard
            .workspaces
            .insert(normalized.clone(), plane.to_string());
        Ok(WorkspacePlaneBinding {
            workspace: normalized,
            plane_id: plane.to_string(),
        })
    }

    pub fn clear_workspace_binding(&self, workspace: &str) -> io::Result<bool> {
        let Some(normalized) = normalize_workspace_path(workspace) else {
            return Ok(false);
        };
        let mut guard = self.lock()?;
        if !guard.workspaces.contains_key(&normalized) {
            return Ok(false);
        }
        self.db()?.delete_workspace_plane(&normalized)?;
        guard.workspaces.remove(&normalized);
        Ok(true)
    }

    pub fn default_plane(&self) -> Option<String> {
        let guard = self.state.lock().ok()?;
        guard.default_plane.clone()
    }

    pub fn set_default_plane(&self, plane_id: Option<&str>) -> io::Result<()> {
        let value = match plane_id.map(str::trim).filter(|id| !id.is_empty()) {
            Some(id) => {
                if !is_valid_plane_id(id) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid execution plane id: {id}"),
                    ));
                }
                Some(id.to_string())
            }
            None => None,
        };
        let mut guard = self.lock()?;
        self.db()?
            .set_plane_router_meta(DEFAULT_PLANE_META_KEY, value.as_deref())?;
        guard.default_plane = value;
        Ok(())
    }

    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, PlaneBindingsFile>> {
        self.state
            .lock()
            .map_err(|_| io::Error::other("session plane bindings lock poisoned"))
    }

    fn db(&self) -> io::Result<&crate::store::StateDb> {
        self.db
            .as_deref()
            .map_err(|msg| io::Error::other(msg.clone()))
    }
}

#[cfg(test)]
mod wo_01_1_tests {
    use super::*;

    fn spec(id: &str) -> ExecutionPlaneSpec {
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: String::new(),
            params: Map::new(),
            inject_plane_key: true,
        }
    }

    fn spec_with_param(id: &str, key: &str, value: &str) -> ExecutionPlaneSpec {
        let mut params = Map::new();
        params.insert(key.to_string(), Value::String(value.to_string()));
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: String::new(),
            params,
            inject_plane_key: true,
        }
    }

    fn binding_map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(workspace, plane)| ((*workspace).to_string(), (*plane).to_string()))
            .collect()
    }

    #[test]
    fn wo_01_1_control_tool_registry_covers_fifteen_tools() {
        assert_eq!(MOLTEN_WORKSPACE_HEADER, "x-molten-workspace");
        assert_eq!(MOLTEN_ACTIVATE_HEADER, "x-molten-activate");
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 17);
        let expected = [
            "molten_plane_list",
            "molten_plane_upsert",
            "molten_plane_delete",
            "molten_session_list",
            "molten_session_bind_planes",
            "molten_vault_status",
            "molten_vault_add_pattern",
            "molten_vault_set_policy",
            "molten_state_get",
            "molten_session_get",
            "molten_session_context_get",
            "molten_workspace_list",
            "molten_workspace_bind",
            "molten_workspace_unbind",
            "molten_session_activate",
            "molten_session_sync",
            "molten_call",
        ];
        for name in expected {
            assert!(
                MOLTEN_CONTROL_TOOL_NAMES.contains(&name),
                "missing control tool {name}"
            );
            assert!(is_molten_control_tool(name), "bare name rejected: {name}");
            let prefixed = format!("mcp__local_mcp__{name}");
            assert!(
                is_molten_control_tool(&prefixed),
                "prefixed name rejected: {prefixed}"
            );
        }
        for name in [
            "molten_plane_list_v2",
            "molten_state",
            "molten_workspace",
            "read_file",
            "mcp__local_mcp__other_tool",
        ] {
            assert!(
                !is_molten_control_tool(name),
                "unexpected control tool {name}"
            );
        }
        let plane = spec_with_param("alpha", "workspace_root", "/alpha");
        let args = serde_json::json!({"session": "s1"});
        assert_eq!(
            inject_plane_arguments("molten_workspace_bind", &args, &plane),
            args
        );
        assert_eq!(
            inject_plane_arguments("mcp__local_mcp__molten_state_get", &args, &plane),
            args
        );
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "_molten_plane": {"type": "string"},
                "workspace_root": {"type": "string"},
                "session": {"type": "string"}
            },
            "required": ["workspace_root", "session"]
        });
        assert_eq!(
            strip_plane_keys_from_schema("molten_state_get", &schema, &plane),
            schema
        );
    }

    #[test]
    fn strict_schema_omits_undeclared_molten_plane_key() {
        let plane = spec_with_param("local", "workdir", "/workspace");
        let args = serde_json::json!({"file_path": "/a.rs"});

        let strict_without_key = serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "file_path": {"type": "string"}
            }
        });
        let out =
            inject_plane_arguments_for_schema("Edit", &args, &plane, Some(&strict_without_key));
        assert!(out.get("_molten_plane").is_none());
        assert_eq!(out["workdir"], serde_json::json!("/workspace"));

        let strict_with_key = serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "file_path": {"type": "string"},
                "_molten_plane": {"type": "string"}
            }
        });
        let out_allowed =
            inject_plane_arguments_for_schema("Edit", &args, &plane, Some(&strict_with_key));
        assert_eq!(out_allowed["_molten_plane"], serde_json::json!("local"));

        let open_schema = serde_json::json!({
            "type": "object",
            "properties": {
                "file_path": {"type": "string"}
            }
        });
        let out_open = inject_plane_arguments_for_schema("Read", &args, &plane, Some(&open_schema));
        assert_eq!(out_open["_molten_plane"], serde_json::json!("local"));
    }

    #[test]
    fn wo_01_1_normalize_workspace_path_rules() {
        assert_eq!(
            normalize_workspace_path("/proj/alpha/sub/"),
            Some("/proj/alpha/sub".to_string())
        );
        assert_eq!(
            normalize_workspace_path("  /proj//alpha///sub/  "),
            Some("/proj/alpha/sub".to_string())
        );
        assert_eq!(
            normalize_workspace_path("\\proj\\alpha\\sub\\"),
            Some("/proj/alpha/sub".to_string())
        );
        assert_eq!(normalize_workspace_path("/"), Some("/".to_string()));
        assert_eq!(normalize_workspace_path("///"), Some("/".to_string()));
        assert_eq!(normalize_workspace_path("C:\\"), Some("C:/".to_string()));
        assert_eq!(normalize_workspace_path("C://"), Some("C:/".to_string()));
        assert_eq!(
            normalize_workspace_path("C:\\Work\\Repo\\"),
            Some("C:/Work/Repo".to_string())
        );
        assert_eq!(
            normalize_workspace_path("proj/alpha/"),
            Some("proj/alpha".to_string())
        );
        assert_eq!(normalize_workspace_path(""), None);
        assert_eq!(normalize_workspace_path("   "), None);
        assert_eq!(normalize_workspace_path("/proj/\u{0000}bad"), None);
        assert_eq!(normalize_workspace_path("/proj/bad\nline"), None);
        assert_eq!(normalize_workspace_path("/proj/bad\ttab"), None);
    }

    #[test]
    fn wo_01_1_match_workspace_boundary_and_longest_prefix() {
        let map = binding_map(&[
            ("/", "root"),
            ("/proj/alpha", "alpha"),
            ("/proj/alpha/sub", "alpha-sub"),
            ("/proj/alpha-other", "alpha-other"),
        ]);
        assert_eq!(
            match_workspace_plane("/proj/alpha/sub/deep/file", &map),
            Some(("/proj/alpha/sub".to_string(), "alpha-sub".to_string()))
        );
        assert_eq!(
            match_workspace_plane("/proj/alpha/sub/", &map),
            Some(("/proj/alpha/sub".to_string(), "alpha-sub".to_string()))
        );
        assert_eq!(
            match_workspace_plane("/proj/alpha", &map),
            Some(("/proj/alpha".to_string(), "alpha".to_string()))
        );
        assert_eq!(
            match_workspace_plane("/proj/alpha/other", &map),
            Some(("/proj/alpha".to_string(), "alpha".to_string()))
        );
        assert_eq!(
            match_workspace_plane("/proj/alpha-other/app", &map),
            Some(("/proj/alpha-other".to_string(), "alpha-other".to_string()))
        );
        assert_eq!(
            match_workspace_plane("/elsewhere", &map),
            Some(("/".to_string(), "root".to_string()))
        );

        let sibling_only = binding_map(&[("/proj/alpha", "alpha")]);
        assert_eq!(
            match_workspace_plane("/proj/alpha-other", &sibling_only),
            None
        );
        assert_eq!(
            match_workspace_plane("/proj/alpha-other/nested", &sibling_only),
            None
        );
        assert_eq!(match_workspace_plane("/proj/alpha2", &sibling_only), None);
        assert_eq!(
            match_workspace_plane(" /proj//alpha/sub/ ", &sibling_only),
            Some(("/proj/alpha".to_string(), "alpha".to_string()))
        );

        let unnormalized_key = binding_map(&[("/proj//alpha/", " alpha ")]);
        assert_eq!(
            match_workspace_plane("/proj/alpha/sub", &unnormalized_key),
            Some(("/proj/alpha".to_string(), "alpha".to_string()))
        );

        let windows = binding_map(&[("C:\\Work", "win"), ("C:\\", "winroot")]);
        assert_eq!(
            match_workspace_plane("C:\\Work\\Sub\\", &windows),
            Some(("C:/Work".to_string(), "win".to_string()))
        );
        assert_eq!(
            match_workspace_plane("C:\\Other\\Sub", &windows),
            Some(("C:/".to_string(), "winroot".to_string()))
        );

        let empty: BTreeMap<String, String> = BTreeMap::new();
        assert_eq!(match_workspace_plane("/proj/alpha", &empty), None);
        assert_eq!(match_workspace_plane("", &sibling_only), None);
        assert_eq!(match_workspace_plane("   ", &sibling_only), None);
        assert_eq!(
            match_workspace_plane("/proj/\u{0001}bad", &sibling_only),
            None
        );
        let invalid_key = binding_map(&[("   ", "alpha")]);
        assert_eq!(match_workspace_plane("/proj/alpha", &invalid_key), None);
    }

    #[test]
    fn wo_01_1_session_plane_bindings_workspace_and_default_persist() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ledger = SessionPlaneBindings::new(dir.path());
        assert!(ledger.workspace_bindings().is_empty());
        assert!(ledger.workspace_binding_list().is_empty());
        assert_eq!(ledger.default_plane(), None);

        let stored = ledger
            .set_workspace_binding(" /proj/alpha/ ", " alpha ")
            .expect("bind alpha");
        assert_eq!(
            stored,
            WorkspacePlaneBinding {
                workspace: "/proj/alpha".to_string(),
                plane_id: "alpha".to_string(),
            }
        );
        ledger
            .set_workspace_binding("/proj/beta", "beta")
            .expect("bind beta");
        ledger
            .set_default_plane(Some(" alpha "))
            .expect("set default");

        assert_eq!(
            ledger.workspace_bindings(),
            binding_map(&[("/proj/alpha", "alpha"), ("/proj/beta", "beta")])
        );
        assert_eq!(
            ledger.workspace_binding_list(),
            vec![
                WorkspacePlaneBinding {
                    workspace: "/proj/alpha".to_string(),
                    plane_id: "alpha".to_string(),
                },
                WorkspacePlaneBinding {
                    workspace: "/proj/beta".to_string(),
                    plane_id: "beta".to_string(),
                },
            ]
        );
        assert_eq!(ledger.default_plane(), Some("alpha".to_string()));

        assert_eq!(SESSION_PLANES_FILE, crate::store::STATE_DB_FILENAME);
        assert!(!dir.path().join("session_planes.json").exists());
        let file = dir.path().join(crate::store::STATE_DB_FILENAME);
        assert!(file.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&file)
                .expect("metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        let reopened = SessionPlaneBindings::new(dir.path());
        assert_eq!(
            reopened.workspace_bindings(),
            binding_map(&[("/proj/alpha", "alpha"), ("/proj/beta", "beta")])
        );
        assert_eq!(
            reopened.workspace_binding_list(),
            vec![
                WorkspacePlaneBinding {
                    workspace: "/proj/alpha".to_string(),
                    plane_id: "alpha".to_string(),
                },
                WorkspacePlaneBinding {
                    workspace: "/proj/beta".to_string(),
                    plane_id: "beta".to_string(),
                },
            ]
        );
        assert_eq!(reopened.default_plane(), Some("alpha".to_string()));

        reopened
            .set_default_plane(Some("beta"))
            .expect("switch default");
        assert_eq!(
            SessionPlaneBindings::new(dir.path()).default_plane(),
            Some("beta".to_string())
        );
        reopened.set_default_plane(None).expect("clear default");
        assert_eq!(SessionPlaneBindings::new(dir.path()).default_plane(), None);
        reopened
            .set_default_plane(Some("alpha"))
            .expect("restore default");
        reopened
            .set_default_plane(Some("   "))
            .expect("blank clears default");
        assert_eq!(SessionPlaneBindings::new(dir.path()).default_plane(), None);

        assert!(
            reopened
                .clear_workspace_binding("/proj/alpha/")
                .expect("clear alpha")
        );
        assert!(
            !reopened
                .clear_workspace_binding("/proj/alpha")
                .expect("clear alpha again")
        );
        assert!(
            !reopened
                .clear_workspace_binding("/proj/missing")
                .expect("clear missing")
        );
        assert!(
            !reopened
                .clear_workspace_binding("   ")
                .expect("clear blank")
        );
        assert_eq!(
            SessionPlaneBindings::new(dir.path()).workspace_bindings(),
            binding_map(&[("/proj/beta", "beta")])
        );

        for (workspace, plane) in [
            ("", "alpha"),
            ("   ", "alpha"),
            ("/proj/\u{0007}bad", "alpha"),
            ("/proj/gamma", "Bad Id!"),
            ("/proj/gamma", ""),
        ] {
            let err = ledger
                .set_workspace_binding(workspace, plane)
                .expect_err("invalid workspace binding");
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
        let err = ledger
            .set_default_plane(Some("Bad Id!"))
            .expect_err("invalid default plane");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let fresh = SessionPlaneBindings::new(dir.path());
        assert_eq!(
            fresh.workspace_bindings(),
            binding_map(&[("/proj/beta", "beta")])
        );
        assert_eq!(fresh.default_plane(), None);

        let db = crate::store::StateDb::open(dir.path()).expect("open state.db");
        let legacy_table_exists: bool = db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'plane_router_ledger'",
                    [],
                    |_| Ok(true),
                )
                .optional()
            })
            .expect("check sqlite_master")
            .unwrap_or(false);
        assert!(
            !legacy_table_exists,
            "new databases must not create plane_router_ledger"
        );
        assert_eq!(
            db.load_workspace_planes().expect("load workspace_planes"),
            binding_map(&[("/proj/beta", "beta")])
        );
        assert_eq!(
            db.get_plane_router_meta("default_plane")
                .expect("load default_plane meta"),
            None
        );
    }

    #[test]
    fn wo_01_2_legacy_plane_router_ledger_migrates_once_and_drops_table() {
        let legacy_dir = tempfile::tempdir().expect("legacy tempdir");
        let legacy_db =
            crate::store::StateDb::open(legacy_dir.path()).expect("open legacy state.db");
        let legacy_json = r#"{
            "templates": [
                {"id": "gpu", "description": "old", "params": {"tier": "v1"}},
                {"id": "gpu", "description": "new", "params": {"tier": "v2"}},
                {"id": "cpu", "description": "cpu node", "params": {}}
            ],
            "sessions": {
                "sess-1": [],
                "sess-2": [{"id": "gpu", "params": {"slot": 1}}]
            },
            "workspaces": {
                "/proj/alpha": "gpu"
            },
            "default_plane": "cpu"
        }"#;
        legacy_db
            .with_tx(|tx| {
                tx.execute_batch(
                    "CREATE TABLE plane_router_ledger (
                        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                        state_json TEXT NOT NULL,
                        updated_at INTEGER NOT NULL
                    );",
                )?;
                tx.execute(
                    "INSERT INTO plane_router_ledger (singleton_id, state_json, updated_at)
                     VALUES (1, ?1, ?2)",
                    rusqlite::params![legacy_json, crate::store::now_ms()],
                )?;
                Ok(())
            })
            .expect("seed legacy state_json row");

        let legacy = SessionPlaneBindings::new(legacy_dir.path());
        assert_eq!(legacy.templates().len(), 2);
        assert_eq!(
            legacy.template("gpu").expect("gpu template").description,
            "new"
        );
        assert_eq!(legacy.session_binding("sess-1"), Some(Vec::new()));
        assert_eq!(
            legacy
                .session_binding("sess-2")
                .expect("sess-2 binding")
                .len(),
            1
        );
        assert_eq!(
            legacy.workspace_bindings(),
            binding_map(&[("/proj/alpha", "gpu")])
        );
        assert_eq!(legacy.default_plane(), Some("cpu".to_string()));

        let legacy_exists_after: bool = legacy_db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'plane_router_ledger'",
                    [],
                    |_| Ok(true),
                )
                .optional()
            })
            .expect("check legacy table dropped")
            .unwrap_or(false);
        assert!(!legacy_exists_after, "legacy table should be dropped");

        let tpl_rows = legacy_db
            .load_plane_templates_json()
            .expect("load migrated templates");
        assert_eq!(tpl_rows.len(), 2);
        assert!(tpl_rows.contains_key("cpu"));
        assert!(tpl_rows.get("gpu").expect("gpu json").contains("\"v2\""));
        let sess_rows = legacy_db
            .load_plane_session_bindings_json()
            .expect("load migrated sessions");
        assert_eq!(sess_rows.len(), 2);
        assert_eq!(sess_rows.get("sess-1").map(String::as_str), Some("[]"));
        assert_eq!(
            legacy_db
                .load_workspace_planes()
                .expect("load migrated workspaces"),
            binding_map(&[("/proj/alpha", "gpu")])
        );
        assert_eq!(
            legacy_db
                .get_plane_router_meta("default_plane")
                .expect("load migrated default_plane"),
            Some("cpu".to_string())
        );
        assert!(!legacy_dir.path().join("session_planes.json").exists());

        legacy
            .set_default_plane(Some("gpu"))
            .expect("legacy set default");
        legacy
            .set_workspace_binding("/proj/beta", "cpu")
            .expect("legacy set workspace");
        legacy
            .upsert_template(&spec_with_param("edge", "region", "us"))
            .expect("legacy upsert template");
        legacy
            .set_session_binding("sess-3", &[spec("edge")])
            .expect("legacy set session");

        let reopened_legacy = SessionPlaneBindings::new(legacy_dir.path());
        assert_eq!(reopened_legacy.templates().len(), 3);
        assert_eq!(
            reopened_legacy
                .session_binding("sess-3")
                .expect("sess-3 reopened")[0]
                .id,
            "edge"
        );
        assert_eq!(
            reopened_legacy.workspace_bindings(),
            binding_map(&[("/proj/alpha", "gpu"), ("/proj/beta", "cpu")])
        );
        assert_eq!(reopened_legacy.default_plane(), Some("gpu".to_string()));
        assert!(!legacy_dir.path().join("session_planes.json").exists());

        let legacy_exists_reopen: bool = legacy_db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'plane_router_ledger'",
                    [],
                    |_| Ok(true),
                )
                .optional()
            })
            .expect("check legacy table stays absent")
            .unwrap_or(false);
        assert!(!legacy_exists_reopen);

        let failed_dir = tempfile::tempdir().expect("failed migrate tempdir");
        let failed_db =
            crate::store::StateDb::open(failed_dir.path()).expect("open failed migrate db");
        failed_db
            .with_tx(|tx| {
                tx.execute_batch(
                    "CREATE TABLE plane_router_ledger (
                        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                        state_json TEXT NOT NULL,
                        updated_at INTEGER NOT NULL
                    );
                    CREATE TRIGGER abort_migrate_ws
                    BEFORE INSERT ON workspace_planes
                    BEGIN
                        SELECT RAISE(ABORT, 'inject migrate failure');
                    END;",
                )?;
                tx.execute(
                    "INSERT INTO plane_router_ledger (singleton_id, state_json, updated_at)
                     VALUES (1, ?1, ?2)",
                    rusqlite::params![legacy_json, crate::store::now_ms()],
                )?;
                Ok(())
            })
            .expect("seed failing legacy migrate db");
        let failed_ledger = SessionPlaneBindings::new(failed_dir.path());
        assert!(failed_ledger.templates().is_empty());
        assert!(failed_ledger.workspace_bindings().is_empty());
        let migrate_err = failed_ledger
            .set_default_plane(Some("cpu"))
            .expect_err("failed migration puts ledger in error state")
            .to_string();
        assert!(
            migrate_err.starts_with("failed to migrate plane_router_ledger:"),
            "unexpected error: {migrate_err}"
        );
        assert!(
            failed_db
                .load_plane_templates_json()
                .expect("templates rolled back")
                .is_empty()
        );
        let kept_legacy: bool = failed_db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'plane_router_ledger'",
                    [],
                    |_| Ok(true),
                )
                .optional()
            })
            .expect("check failed legacy table preserved")
            .unwrap_or(false);
        assert!(kept_legacy, "failed migration must preserve legacy table");
    }

    #[test]
    fn wo_01_1_session_plane_bindings_db_write_failure_keeps_memory_clean() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ledger = SessionPlaneBindings::new(dir.path());
        let db = crate::store::StateDb::open(dir.path()).expect("open state.db");

        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_ws_ins BEFORE INSERT ON workspace_planes
                 BEGIN SELECT RAISE(ABORT, 'inject ws insert failure'); END;
                 CREATE TRIGGER fail_ws_upd BEFORE UPDATE ON workspace_planes
                 BEGIN SELECT RAISE(ABORT, 'inject ws update failure'); END;
                 CREATE TRIGGER fail_ws_del BEFORE DELETE ON workspace_planes
                 BEGIN SELECT RAISE(ABORT, 'inject ws delete failure'); END;
                 CREATE TRIGGER fail_meta_ins BEFORE INSERT ON plane_router_meta
                 BEGIN SELECT RAISE(ABORT, 'inject meta insert failure'); END;
                 CREATE TRIGGER fail_meta_upd BEFORE UPDATE ON plane_router_meta
                 BEGIN SELECT RAISE(ABORT, 'inject meta update failure'); END;
                 CREATE TRIGGER fail_meta_del BEFORE DELETE ON plane_router_meta
                 BEGIN SELECT RAISE(ABORT, 'inject meta delete failure'); END;
                 CREATE TRIGGER fail_tpl_ins BEFORE INSERT ON plane_templates
                 BEGIN SELECT RAISE(ABORT, 'inject tpl insert failure'); END;
                 CREATE TRIGGER fail_tpl_upd BEFORE UPDATE ON plane_templates
                 BEGIN SELECT RAISE(ABORT, 'inject tpl update failure'); END;
                 CREATE TRIGGER fail_tpl_del BEFORE DELETE ON plane_templates
                 BEGIN SELECT RAISE(ABORT, 'inject tpl delete failure'); END;
                 CREATE TRIGGER fail_sess_ins BEFORE INSERT ON plane_session_bindings
                 BEGIN SELECT RAISE(ABORT, 'inject sess insert failure'); END;
                 CREATE TRIGGER fail_sess_upd BEFORE UPDATE ON plane_session_bindings
                 BEGIN SELECT RAISE(ABORT, 'inject sess update failure'); END;
                 CREATE TRIGGER fail_sess_del BEFORE DELETE ON plane_session_bindings
                 BEGIN SELECT RAISE(ABORT, 'inject sess delete failure'); END;",
            )
        })
        .expect("install insert/update/delete triggers");

        assert!(
            ledger
                .set_workspace_binding("/proj/alpha", "alpha")
                .is_err()
        );
        assert!(ledger.set_default_plane(Some("alpha")).is_err());
        assert!(ledger.upsert_template(&spec("alpha")).is_err());
        assert!(
            ledger
                .set_session_binding("sess-a", &[spec("alpha")])
                .is_err()
        );
        assert!(ledger.workspace_bindings().is_empty());
        assert_eq!(ledger.default_plane(), None);
        assert!(ledger.templates().is_empty());
        assert!(ledger.session_bindings().is_empty());

        db.with_conn(|conn| {
            conn.execute_batch(
                "DROP TRIGGER fail_ws_ins;
                 DROP TRIGGER fail_meta_ins;
                 DROP TRIGGER fail_tpl_ins;
                 DROP TRIGGER fail_sess_ins;",
            )
        })
        .expect("drop insert triggers");

        ledger
            .set_workspace_binding("/proj/alpha", "alpha")
            .expect("insert workspace");
        ledger
            .set_default_plane(Some("alpha"))
            .expect("insert default");
        ledger
            .upsert_template(&spec_with_param("alpha", "k", "v1"))
            .expect("insert template");
        ledger
            .set_session_binding("sess-a", &[spec("alpha")])
            .expect("insert session binding");

        assert!(ledger.set_workspace_binding("/proj/alpha", "beta").is_err());
        assert!(ledger.clear_workspace_binding("/proj/alpha").is_err());
        assert!(ledger.set_default_plane(Some("beta")).is_err());
        assert!(ledger.set_default_plane(None).is_err());
        assert!(
            ledger
                .upsert_template(&spec_with_param("alpha", "k", "v2"))
                .is_err()
        );
        assert!(ledger.delete_template("alpha").is_err());
        assert!(
            ledger
                .set_session_binding("sess-a", &[spec("beta")])
                .is_err()
        );
        assert!(ledger.clear_session_binding("sess-a").is_err());

        assert_eq!(
            ledger.workspace_bindings(),
            binding_map(&[("/proj/alpha", "alpha")])
        );
        assert_eq!(ledger.default_plane(), Some("alpha".to_string()));
        assert_eq!(
            ledger.template("alpha").expect("alpha kept").params["k"],
            Value::String("v1".to_string())
        );
        assert_eq!(
            ledger.session_binding("sess-a").expect("sess-a kept")[0].id,
            "alpha"
        );

        let reopened = SessionPlaneBindings::new(dir.path());
        assert_eq!(reopened.default_plane(), Some("alpha".to_string()));
        assert_eq!(
            reopened.workspace_bindings(),
            binding_map(&[("/proj/alpha", "alpha")])
        );
        assert_eq!(
            reopened.template("alpha").expect("alpha reopened").params["k"],
            Value::String("v1".to_string())
        );
        assert_eq!(
            reopened.session_binding("sess-a").expect("sess-a reopened")[0].id,
            "alpha"
        );
        assert!(!dir.path().join("session_planes.json").exists());

        let file_as_dir = dir.path().join("not-a-directory");
        std::fs::write(&file_as_dir, b"blocked").expect("write blocking file");
        let broken = SessionPlaneBindings::new(&file_as_dir);
        assert!(broken.set_default_plane(Some("alpha")).is_err());
        assert!(
            broken
                .set_workspace_binding("/proj/gamma", "gamma")
                .is_err()
        );
        assert!(broken.upsert_template(&spec("tmpl-blocked")).is_err());
        assert!(
            broken
                .set_session_binding("sess-blocked", &[spec("alpha")])
                .is_err()
        );
        assert_eq!(broken.default_plane(), None);
        assert!(broken.workspace_bindings().is_empty());
        assert!(broken.templates().is_empty());
        assert!(broken.session_bindings().is_empty());
        assert_eq!(
            std::fs::read(&file_as_dir).expect("read blocking file"),
            b"blocked"
        );

        let corrupt_tpl_dir = tempfile::tempdir().expect("corrupt tpl tempdir");
        let corrupt_tpl_db =
            crate::store::StateDb::open(corrupt_tpl_dir.path()).expect("open corrupt tpl db");
        corrupt_tpl_db
            .upsert_plane_template_json("bad-tpl", "{not-valid-json")
            .expect("seed corrupt template json");
        let corrupt_tpl = SessionPlaneBindings::new(corrupt_tpl_dir.path());
        assert!(corrupt_tpl.templates().is_empty());
        let corrupt_tpl_err = corrupt_tpl
            .set_default_plane(Some("alpha"))
            .expect_err("corrupt plane_templates rejects writes")
            .to_string();
        assert!(
            corrupt_tpl_err.starts_with("corrupted plane_templates spec_json for bad-tpl:"),
            "unexpected error: {corrupt_tpl_err}"
        );
        assert!(corrupt_tpl.upsert_template(&spec("good-tpl")).is_err());
        assert_eq!(
            corrupt_tpl_db
                .load_plane_templates_json()
                .expect("read preserved template json")
                .get("bad-tpl")
                .map(String::as_str),
            Some("{not-valid-json")
        );

        let corrupt_sess_dir = tempfile::tempdir().expect("corrupt sess tempdir");
        let corrupt_sess_db =
            crate::store::StateDb::open(corrupt_sess_dir.path()).expect("open corrupt sess db");
        corrupt_sess_db
            .upsert_plane_session_binding_json("sess-bad", "{not-valid-json")
            .expect("seed corrupt session json");
        let corrupt_sess = SessionPlaneBindings::new(corrupt_sess_dir.path());
        assert!(corrupt_sess.session_bindings().is_empty());
        let corrupt_sess_err = corrupt_sess
            .set_workspace_binding("/proj/alpha", "alpha")
            .expect_err("corrupt plane_session_bindings rejects writes")
            .to_string();
        assert!(
            corrupt_sess_err
                .starts_with("corrupted plane_session_bindings specs_json for sess-bad:"),
            "unexpected error: {corrupt_sess_err}"
        );
        assert_eq!(
            corrupt_sess_db
                .load_plane_session_bindings_json()
                .expect("read preserved session json")
                .get("sess-bad")
                .map(String::as_str),
            Some("{not-valid-json")
        );

        let corrupt_dir = tempfile::tempdir().expect("corrupt legacy tempdir");
        let corrupt_db = crate::store::StateDb::open(corrupt_dir.path()).expect("open corrupt db");
        corrupt_db
            .with_tx(|tx| {
                tx.execute_batch(
                    "CREATE TABLE plane_router_ledger (
                        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                        state_json TEXT NOT NULL,
                        updated_at INTEGER NOT NULL
                    );",
                )?;
                tx.execute(
                    "INSERT INTO plane_router_ledger (singleton_id, state_json, updated_at)
                     VALUES (1, ?1, ?2)",
                    rusqlite::params!["{not-valid-json", crate::store::now_ms()],
                )?;
                Ok(())
            })
            .expect("seed corrupt legacy json");
        let corrupt = SessionPlaneBindings::new(corrupt_dir.path());
        assert!(corrupt.workspace_bindings().is_empty());
        assert!(corrupt.templates().is_empty());
        assert_eq!(corrupt.default_plane(), None);
        let corrupt_err = corrupt
            .set_default_plane(Some("alpha"))
            .expect_err("corrupt ledger rejects default plane update")
            .to_string();
        assert!(
            corrupt_err.starts_with("corrupted plane_router_ledger state_json:"),
            "unexpected error: {corrupt_err}"
        );
        assert!(
            corrupt
                .set_workspace_binding("/proj/alpha", "alpha")
                .is_err()
        );
        assert!(corrupt.upsert_template(&spec("tmpl-a")).is_err());
        assert!(
            corrupt
                .set_session_binding("sess-a", &[spec("alpha")])
                .is_err()
        );
        let preserved_json: String = corrupt_db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT state_json FROM plane_router_ledger WHERE singleton_id = 1",
                    [],
                    |row| row.get(0),
                )
            })
            .expect("read preserved corrupt json");
        assert_eq!(preserved_json, "{not-valid-json");

        let read_err_dir = tempfile::tempdir().expect("read err tempdir");
        let read_err_db =
            crate::store::StateDb::open(read_err_dir.path()).expect("open read err db");
        read_err_db
            .with_conn(|conn| {
                conn.execute_batch("CREATE TABLE plane_router_ledger (wrong_col TEXT);")
            })
            .expect("create bad plane_router_ledger schema");
        let read_broken = SessionPlaneBindings::new(read_err_dir.path());
        assert!(read_broken.default_plane().is_none());
        let read_err = read_broken
            .set_default_plane(Some("alpha"))
            .expect_err("unreadable ledger rejects default plane update")
            .to_string();
        assert!(
            read_err.starts_with("failed to load plane_router_ledger:"),
            "unexpected error: {read_err}"
        );
        assert!(
            read_broken
                .set_workspace_binding("/proj/alpha", "alpha")
                .is_err()
        );
    }

    #[test]
    fn wo_01_1_resolve_target_plane_priority_and_errors() {
        let templates = vec![
            spec_with_param("alpha", "workspace_root", "/alpha"),
            spec_with_param("beta", "workspace_root", "/beta"),
            spec_with_param("gamma", "workspace_root", "/gamma"),
        ];
        let bindings = binding_map(&[("/proj/alpha", "alpha"), ("/proj/beta", "beta")]);
        let inline_session = vec![spec_with_param("beta", "inline", "keep")];

        let resolved = resolve_target_plane(
            Some("alpha"),
            Some(r#"[{"id":"gamma","params":{"mode":"json"}}]"#),
            Some(&inline_session),
            Some("/proj/alpha/x"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("header json override");
        assert_eq!(resolved.source, PlaneRouteSource::HeaderOverride);
        assert_eq!(resolved.matched_workspace, None);
        let plane = resolved.plane.expect("header json plane");
        assert_eq!(plane.id, "gamma");
        assert_eq!(
            plane.params.get("mode"),
            Some(&Value::String("json".to_string()))
        );
        assert!(plane.params.get("workspace_root").is_none());

        let resolved = resolve_target_plane(
            Some(" alpha , beta "),
            None,
            Some(&inline_session),
            Some("/proj/alpha/x"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("header string override");
        assert_eq!(resolved.source, PlaneRouteSource::HeaderOverride);
        assert_eq!(resolved.matched_workspace, None);
        let plane = resolved.plane.expect("header string plane");
        assert_eq!(plane.id, "alpha");
        assert_eq!(
            plane.params.get("workspace_root"),
            Some(&Value::String("/alpha".to_string()))
        );

        let resolved = resolve_target_plane(
            Some("local"),
            None,
            None,
            None,
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("local fallback in header");
        assert_eq!(resolved.source, PlaneRouteSource::HeaderOverride);
        let plane = resolved.plane.expect("local plane");
        assert_eq!(
            plane,
            ExecutionPlaneSpec {
                id: "local".to_string(),
                description: String::new(),
                params: Map::new(),
                inject_plane_key: true,
            }
        );

        let resolved = resolve_target_plane(
            None,
            Some("[]"),
            Some(&inline_session),
            Some("/proj/alpha/x"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("empty header json array");
        assert_eq!(resolved.source, PlaneRouteSource::HeaderOverride);
        assert!(resolved.plane.is_none());
        assert_eq!(resolved.matched_workspace, None);

        assert_eq!(
            resolve_target_plane(
                Some("unknown-plane"),
                None,
                None,
                None,
                &bindings,
                None,
                &templates
            ),
            Err(PlaneResolveError::UnknownPlane("unknown-plane".to_string()))
        );
        assert_eq!(
            resolve_target_plane(
                Some("Bad Id!"),
                None,
                None,
                None,
                &bindings,
                None,
                &templates
            ),
            Err(PlaneResolveError::InvalidPlaneId("Bad Id!".to_string()))
        );
        let err = resolve_target_plane(
            None,
            Some("{not json"),
            None,
            None,
            &bindings,
            None,
            &templates,
        )
        .expect_err("broken header json");
        assert!(
            matches!(&err, PlaneResolveError::InvalidHeader(message) if message.contains(MOLTEN_PLANES_JSON_HEADER))
        );
        assert_eq!(
            resolve_target_plane(
                None,
                Some(r#"[{"id":"Bad Id!"}]"#),
                None,
                None,
                &bindings,
                None,
                &templates
            ),
            Err(PlaneResolveError::InvalidPlaneId("Bad Id!".to_string()))
        );

        let resolved = resolve_target_plane(
            None,
            None,
            Some(&inline_session),
            Some("/proj/alpha/x"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("session binding");
        assert_eq!(resolved.source, PlaneRouteSource::SessionBinding);
        assert_eq!(resolved.matched_workspace, None);
        let plane = resolved.plane.expect("session plane");
        assert_eq!(plane.id, "beta");
        assert_eq!(
            plane.params.get("inline"),
            Some(&Value::String("keep".to_string()))
        );
        assert!(plane.params.get("workspace_root").is_none());

        let bare_session = vec![spec("beta")];
        let resolved = resolve_target_plane(
            None,
            None,
            Some(&bare_session),
            Some("/proj/alpha/x"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("session binding fills template");
        assert_eq!(resolved.source, PlaneRouteSource::SessionBinding);
        let plane = resolved.plane.expect("session template plane");
        assert_eq!(plane.id, "beta");
        assert_eq!(
            plane.params.get("workspace_root"),
            Some(&Value::String("/beta".to_string()))
        );

        let local_session = vec![spec("local")];
        let resolved = resolve_target_plane(
            None,
            None,
            Some(&local_session),
            None,
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("session local");
        assert_eq!(resolved.source, PlaneRouteSource::SessionBinding);
        assert_eq!(resolved.plane.expect("local session plane").id, "local");

        assert_eq!(
            resolve_target_plane(
                None,
                None,
                Some(&[spec("Bad!")]),
                None,
                &bindings,
                None,
                &templates
            ),
            Err(PlaneResolveError::InvalidPlaneId("Bad!".to_string()))
        );

        let empty_session: [ExecutionPlaneSpec; 0] = [];
        let resolved = resolve_target_plane(
            None,
            None,
            Some(&empty_session),
            Some("/proj/alpha/sub"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("workspace binding");
        assert_eq!(resolved.source, PlaneRouteSource::WorkspaceBinding);
        assert_eq!(resolved.matched_workspace, Some("/proj/alpha".to_string()));
        let plane = resolved.plane.expect("workspace plane");
        assert_eq!(plane.id, "alpha");
        assert_eq!(
            plane.params.get("workspace_root"),
            Some(&Value::String("/alpha".to_string()))
        );

        let dynamic_bindings = binding_map(&[("/proj//dyn/", "worker-1")]);
        let resolved = resolve_target_plane(
            None,
            None,
            None,
            Some("/proj/dyn/app/"),
            &dynamic_bindings,
            Some("gamma"),
            &templates,
        )
        .expect("dynamic workspace plane");
        assert_eq!(resolved.source, PlaneRouteSource::WorkspaceBinding);
        assert_eq!(resolved.matched_workspace, Some("/proj/dyn".to_string()));
        assert_eq!(
            resolved.plane.expect("dynamic plane"),
            ExecutionPlaneSpec {
                id: "worker-1".to_string(),
                description: String::new(),
                params: Map::new(),
                inject_plane_key: true,
            }
        );

        let longest_bindings = binding_map(&[("/proj", "alpha"), ("/proj/beta", "beta")]);
        let resolved = resolve_target_plane(
            None,
            None,
            None,
            Some("/proj/beta/x"),
            &longest_bindings,
            Some("gamma"),
            &templates,
        )
        .expect("longest workspace prefix");
        assert_eq!(resolved.source, PlaneRouteSource::WorkspaceBinding);
        assert_eq!(resolved.matched_workspace, Some("/proj/beta".to_string()));
        assert_eq!(resolved.plane.expect("longest plane").id, "beta");

        let resolved = resolve_target_plane(
            None,
            None,
            None,
            Some("/other/place"),
            &bindings,
            Some(" gamma "),
            &templates,
        )
        .expect("global default");
        assert_eq!(resolved.source, PlaneRouteSource::GlobalDefault);
        assert_eq!(resolved.matched_workspace, None);
        let plane = resolved.plane.expect("default plane");
        assert_eq!(plane.id, "gamma");
        assert_eq!(
            plane.params.get("workspace_root"),
            Some(&Value::String("/gamma".to_string()))
        );

        let resolved = resolve_target_plane(
            None,
            None,
            None,
            None,
            &bindings,
            Some("worker-2"),
            &templates,
        )
        .expect("dynamic global default");
        assert_eq!(resolved.source, PlaneRouteSource::GlobalDefault);
        assert_eq!(
            resolved.plane.expect("dynamic default plane"),
            ExecutionPlaneSpec {
                id: "worker-2".to_string(),
                description: String::new(),
                params: Map::new(),
                inject_plane_key: true,
            }
        );

        assert_eq!(
            resolve_target_plane(None, None, None, None, &bindings, Some("Bad!"), &templates),
            Err(PlaneResolveError::InvalidPlaneId("Bad!".to_string()))
        );

        let bad_bindings = binding_map(&[("/proj/bad", "Bad!")]);
        assert_eq!(
            resolve_target_plane(
                None,
                None,
                None,
                Some("/proj/bad/app"),
                &bad_bindings,
                Some("gamma"),
                &templates
            ),
            Err(PlaneResolveError::InvalidPlaneId("Bad!".to_string()))
        );

        let resolved = resolve_target_plane(
            None,
            None,
            None,
            Some("/unmatched"),
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("workspace miss falls through to default");
        assert_eq!(resolved.source, PlaneRouteSource::GlobalDefault);
        assert_eq!(resolved.plane.expect("default plane").id, "gamma");

        let resolved = resolve_target_plane(
            Some(",,,"),
            None,
            None,
            None,
            &bindings,
            Some("gamma"),
            &templates,
        )
        .expect("blank id list falls through");
        assert_eq!(resolved.source, PlaneRouteSource::GlobalDefault);
        assert_eq!(resolved.plane.expect("default plane").id, "gamma");

        let resolved = resolve_target_plane(None, None, None, None, &bindings, None, &templates)
            .expect("client fallback");
        assert_eq!(
            resolved,
            ResolvedPlaneTarget {
                plane: None,
                source: PlaneRouteSource::ClientFallback,
                matched_workspace: None,
            }
        );

        let resolved = resolve_target_plane(
            Some("   "),
            Some("  "),
            Some(&empty_session),
            Some("   "),
            &bindings,
            Some("   "),
            &templates,
        )
        .expect("whitespace treated as absent");
        assert_eq!(resolved.source, PlaneRouteSource::ClientFallback);
        assert!(resolved.plane.is_none());
    }

    #[test]
    fn wo_01_1_route_source_and_target_serde() {
        let cases = [
            (PlaneRouteSource::HeaderOverride, "header-override"),
            (PlaneRouteSource::SessionBinding, "session-binding"),
            (PlaneRouteSource::WorkspaceBinding, "workspace-binding"),
            (PlaneRouteSource::GlobalDefault, "global-default"),
            (PlaneRouteSource::ClientFallback, "client-fallback"),
        ];
        for (source, text) in cases {
            assert_eq!(source.as_str(), text);
            let encoded = serde_json::to_string(&source).expect("serialize source");
            assert_eq!(encoded, format!("\"{text}\""));
            let decoded: PlaneRouteSource =
                serde_json::from_str(&encoded).expect("deserialize source");
            assert_eq!(decoded, source);
        }

        let target = ResolvedPlaneTarget {
            plane: Some(spec_with_param("alpha", "workspace_root", "/alpha")),
            source: PlaneRouteSource::WorkspaceBinding,
            matched_workspace: Some("/proj/alpha".to_string()),
        };
        let json = serde_json::to_value(&target).expect("serialize target");
        assert_eq!(
            json["source"],
            Value::String("workspace-binding".to_string())
        );
        assert_eq!(
            json["matchedWorkspace"],
            Value::String("/proj/alpha".to_string())
        );
        assert_eq!(json["plane"]["id"], Value::String("alpha".to_string()));
        let decoded: ResolvedPlaneTarget =
            serde_json::from_value(json).expect("deserialize target");
        assert_eq!(decoded, target);

        let fallback = ResolvedPlaneTarget {
            plane: None,
            source: PlaneRouteSource::ClientFallback,
            matched_workspace: None,
        };
        let json = serde_json::to_value(&fallback).expect("serialize fallback");
        assert!(json.get("matchedWorkspace").is_none());
        assert_eq!(json["source"], Value::String("client-fallback".to_string()));
        let decoded: ResolvedPlaneTarget =
            serde_json::from_str(r#"{"plane":null,"source":"client-fallback"}"#)
                .expect("deserialize fallback");
        assert_eq!(decoded, fallback);

        let binding = WorkspacePlaneBinding {
            workspace: "/proj/alpha".to_string(),
            plane_id: "alpha".to_string(),
        };
        let json = serde_json::to_value(&binding).expect("serialize binding");
        assert_eq!(
            json,
            serde_json::json!({"workspace": "/proj/alpha", "planeId": "alpha"})
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(id: &str) -> ExecutionPlaneSpec {
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: String::new(),
            params: Map::new(),
            inject_plane_key: true,
        }
    }

    #[test]
    fn parse_ssh_plane_url_parses_destination_port_workspace_and_query() {
        let target = parse_ssh_plane_url("ssh://dev@gpu-box:2222/srv/cuda?harness=qodercli")
            .expect("parse ssh plane url");
        assert_eq!(target.destination, "dev@gpu-box");
        assert_eq!(target.port, Some(2222));
        assert_eq!(target.workspace.as_deref(), Some("/srv/cuda"));
        assert_eq!(target.harness.as_deref(), Some("qodercli"));
        assert_eq!(target.molten_bin, None);
        assert_eq!(target.remote_cmd, None);

        let target = parse_ssh_plane_url(
            "ssh://dev@gpu-box/~/my%20project?harness=dsh&bin=%2Fopt%2Fmolten%20bin/molten&cmd=molten%20mcp-harness%20--idle%3D5",
        )
        .expect("parse encoded ssh plane url");
        assert_eq!(target.destination, "dev@gpu-box");
        assert_eq!(target.port, None);
        assert_eq!(target.workspace.as_deref(), Some("~/my project"));
        assert_eq!(target.harness.as_deref(), Some("dsh"));
        assert_eq!(target.molten_bin.as_deref(), Some("/opt/molten bin/molten"));
        assert_eq!(
            target.remote_cmd.as_deref(),
            Some("molten mcp-harness --idle=5")
        );

        let encoded_slash = parse_ssh_plane_url("ssh://dev@gpu/srv%2Fcuda")
            .expect("percent-encoded path separator");
        assert_eq!(encoded_slash.workspace.as_deref(), Some("/srv/cuda"));

        let bare = parse_ssh_plane_url("ssh://gpu-box").expect("bare host");
        assert_eq!(bare.destination, "gpu-box");
        assert_eq!(bare.port, None);
        assert_eq!(bare.workspace, None);

        let root = parse_ssh_plane_url("ssh://gpu-box/").expect("root path");
        assert_eq!(root.workspace, None);

        let home = parse_ssh_plane_url("ssh://dev@gpu/~/proj").expect("home relative workspace");
        assert_eq!(home.workspace.as_deref(), Some("~/proj"));

        let empty_query = parse_ssh_plane_url("ssh://dev@gpu/srv?harness=&bin=&cmd=")
            .expect("empty query values stay unset");
        assert_eq!(empty_query.harness, None);
        assert_eq!(empty_query.molten_bin, None);
        assert_eq!(empty_query.remote_cmd, None);
    }

    #[test]
    fn parse_ssh_plane_url_rejects_injection_and_malformed_urls() {
        for bad in [
            "",
            "http://dev@gpu/srv",
            "ssh://",
            "ssh:///srv/cuda",
            "ssh://dev@:2222/srv",
            "ssh://dev@gpu:0/srv",
            "ssh://dev@gpu:abc/srv",
            "ssh://dev@gpu:70000/srv",
            "ssh://dev@gpu:/srv",
            "ssh://-oProxyCommand=evil/srv",
            "ssh://-oProxyCommand=evil@gpu/srv",
            "ssh://-dev@gpu/srv",
            "ssh://dev@-oProxyCommand=evil/srv",
            "ssh://dev@gpu;rm/srv",
            "ssh://dev;rm@gpu/srv",
            "ssh://dev@gpu/with space",
            "ssh://dev@gpu/with\tspace",
            "ssh://dev@gpu/bad\nline",
            "ssh://dev@gpu/%0a/bad",
            "ssh://@gpu/srv",
            "ssh://dev@/srv",
            "ssh://dev@gpu/srv?cmd=bad%00zero",
            "ssh://dev@gpu/srv?unknown=%0Acontrol",
            "ssh://dev@gpu/srv?bin=%zz",
            "ssh://dev@gpu/srv?cmd=trailing%",
        ] {
            assert!(
                parse_ssh_plane_url(bad).is_err(),
                "unexpectedly accepted {bad:?}"
            );
        }
    }

    #[test]
    fn validate_plane_endpoints_accepts_http_and_ssh_urls() {
        let endpoints = validate_plane_endpoints(vec![
            PlaneEndpointSpec {
                plane_id: " gpu ".to_string(),
                mcp_url: " ssh://dev@gpu-box:2222/srv/cuda?harness=qodercli ".to_string(),
                ..PlaneEndpointSpec::default()
            },
            PlaneEndpointSpec {
                plane_id: "http".to_string(),
                mcp_url: "https://example.test/mcp".to_string(),
                ..PlaneEndpointSpec::default()
            },
        ])
        .expect("ssh and http endpoints accepted");
        assert_eq!(endpoints.len(), 2);
        assert_eq!(endpoints[0].plane_id, "gpu");
        assert_eq!(
            endpoints[0].mcp_url,
            "ssh://dev@gpu-box:2222/srv/cuda?harness=qodercli"
        );
        assert_eq!(endpoints[1].mcp_url, "https://example.test/mcp");

        let err = validate_plane_endpoints(vec![PlaneEndpointSpec {
            plane_id: "gpu".to_string(),
            mcp_url: "ssh://-oProxyCommand=evil/srv".to_string(),
            ..PlaneEndpointSpec::default()
        }])
        .expect_err("injection ssh url rejected");
        assert!(
            matches!(err, PlaneResolveError::InvalidHeader(message) if message.contains("gpu"))
        );
    }

    #[test]
    fn is_valid_plane_mcp_url_covers_http_and_ssh() {
        assert!(is_valid_plane_mcp_url("http://127.0.0.1:8080/mcp"));
        assert!(is_valid_plane_mcp_url("https://example.test/mcp"));
        assert!(is_valid_plane_mcp_url("ssh://dev@gpu-box:2222/srv/cuda"));
        assert!(!is_valid_plane_mcp_url("ssh://-oProxyCommand=evil"));
        assert!(!is_valid_plane_mcp_url("ftp://example.test/mcp"));
        assert!(!is_valid_plane_mcp_url(""));
        assert!(is_valid_http_mcp_url("http://127.0.0.1:8080/mcp"));
        assert!(!is_valid_http_mcp_url("ssh://dev@gpu-box"));
    }

    #[test]
    fn is_client_local_exec_tool_disables_local_exec_and_preserves_remote_and_interactive() {
        let remote = ["build_project", "Bash"];
        let extra = vec!["custom_exec".to_string(), "  spaced_exec  ".to_string()];

        for local in [
            "Read",
            "Write",
            "Edit",
            "MultiEdit",
            "NotebookEdit",
            "Bash",
            "Glob",
            "Grep",
            "LS",
            "SearchWorkspace",
            "Monitor",
            "apply_patch",
            "run_command",
            "execute_command",
            "read_file",
            "write_file",
            "edit_file",
            "list_dir",
            "grep_search",
            "find_by_name",
            "EnterWorktree",
            "ExitWorktree",
        ] {
            assert!(
                is_client_local_exec_tool(local, &[], &[]),
                "{local} should be disabled"
            );
        }
        assert!(is_client_local_exec_tool("custom_exec", &[], &extra));
        assert!(is_client_local_exec_tool("spaced_exec", &[], &extra));
        assert!(is_client_local_exec_tool("build_project", &remote, &[]));
        assert!(is_client_local_exec_tool("Bash", &remote, &[]));

        for protected in [
            "mcp__gpu__Bash",
            "mcp__local_mcp__molten_state_get",
            "mcp_list",
            "mcp_get",
            "mcp_call",
            "AskUserQuestion",
            "ExitPlanMode",
            "EnterPlanMode",
            "TodoWrite",
            "TodoRead",
            "GetMemory",
            "SearchMemory",
            "UpdateMemory",
            "CreateGoal",
            "GetGoal",
            "UpdateGoal",
            "Skill",
            "Agent",
            "create_team_task",
            "WebSearch",
            "WebFetch",
            "harness_control_plane",
            "get_runtime_context",
            "get_context_block",
            "task_result",
            "molten_plane_list",
        ] {
            assert!(
                !is_client_local_exec_tool(protected, &remote, &extra),
                "{protected} should stay visible"
            );
        }
        assert!(!is_client_local_exec_tool(
            "AskUserQuestion",
            &["AskUserQuestion"],
            &["AskUserQuestion".to_string()]
        ));
        assert!(!is_client_local_exec_tool("SomeUnknownTool", &[], &[]));
    }

    #[test]
    fn execution_plane_policy_helpers_and_reserved_params_are_not_injected() {
        let base = spec("gpu");
        assert!(!base.is_client_mcp());
        assert!(base.disabled_client_tools().is_empty());

        let plane = base
            .clone()
            .with_client_mcp(true)
            .with_disabled_client_tools(vec!["Read".to_string(), "Bash".to_string()]);
        assert!(plane.is_client_mcp());
        assert_eq!(
            plane.disabled_client_tools(),
            vec!["Read".to_string(), "Bash".to_string()]
        );
        assert_eq!(
            plane.params.get(MOLTEN_CLIENT_MCP_PARAM_KEY),
            Some(&Value::Bool(true))
        );
        assert_eq!(
            plane.params.get(MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY),
            Some(&serde_json::json!(["Read", "Bash"]))
        );

        let cleared = plane.clone().with_client_mcp(false);
        assert!(!cleared.is_client_mcp());
        assert!(!cleared.params.contains_key(MOLTEN_CLIENT_MCP_PARAM_KEY));
        let cleared_tools = plane.clone().with_disabled_client_tools(Vec::new());
        assert!(cleared_tools.disabled_client_tools().is_empty());
        assert!(
            !cleared_tools
                .params
                .contains_key(MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY)
        );

        let mut with_business = plane.clone();
        with_business.params.insert(
            "workspace_root".to_string(),
            Value::String("/srv/cuda".to_string()),
        );
        let args = serde_json::json!({"command": "ls"});
        let injected = inject_plane_arguments("Bash", &args, &with_business);
        assert_eq!(injected["command"], serde_json::json!("ls"));
        assert_eq!(injected["workspace_root"], serde_json::json!("/srv/cuda"));
        assert_eq!(injected[MOLTEN_PLANE_ARG_KEY], serde_json::json!("gpu"));
        assert!(injected.get(MOLTEN_CLIENT_MCP_PARAM_KEY).is_none());
        assert!(
            injected
                .get(MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY)
                .is_none()
        );
        let rendered = injected.to_string();
        assert!(!rendered.contains("_molten_client_mcp"));
        assert!(!rendered.contains("_molten_disabled_client_tools"));

        let mut no_plane_key = plane.clone();
        no_plane_key.inject_plane_key = false;
        no_plane_key
            .params
            .insert("_molten_custom_internal".to_string(), Value::Bool(true));
        let injected = inject_plane_arguments("Read", &args, &no_plane_key);
        assert!(injected.get(MOLTEN_PLANE_ARG_KEY).is_none());
        assert!(injected.get("_molten_custom_internal").is_none());
        assert!(injected.get(MOLTEN_CLIENT_MCP_PARAM_KEY).is_none());
        assert!(
            injected
                .get(MOLTEN_DISABLED_CLIENT_TOOLS_PARAM_KEY)
                .is_none()
        );
    }

    #[test]
    fn ssh_plane_target_and_plane_policy_serde_roundtrip() {
        let target = parse_ssh_plane_url(
            "ssh://dev@gpu-box:2222/srv/cuda?harness=qodercli&bin=/usr/local/bin/molten&cmd=molten%20mcp-harness",
        )
        .expect("parse ssh target");
        let encoded = serde_json::to_string(&target).expect("serialize ssh target");
        let decoded: SshPlaneTarget =
            serde_json::from_str(&encoded).expect("deserialize ssh target");
        assert_eq!(decoded, target);

        let plane = spec("gpu")
            .with_client_mcp(true)
            .with_disabled_client_tools(vec!["Bash".to_string()]);
        let encoded = serde_json::to_string(&plane).expect("serialize plane");
        let decoded: ExecutionPlaneSpec =
            serde_json::from_str(&encoded).expect("deserialize plane");
        assert_eq!(decoded, plane);
        assert!(decoded.is_client_mcp());
        assert_eq!(decoded.disabled_client_tools(), vec!["Bash".to_string()]);
    }

    #[test]
    fn activate_control_tool_is_registered_and_exempt_from_plane_injection() {
        assert_eq!(MOLTEN_ACTIVATE_HEADER, "x-molten-activate");
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 17);
        assert!(MOLTEN_CONTROL_TOOL_NAMES.contains(&"molten_session_activate"));
        assert!(is_molten_control_tool("molten_session_activate"));
        assert!(is_molten_control_tool(
            "mcp__local_mcp__molten_session_activate"
        ));
        assert!(!is_molten_control_tool("molten_session_activate_v2"));
        let plane = spec("gpu");
        let args = serde_json::json!({"session": "s1"});
        assert_eq!(
            inject_plane_arguments("molten_session_activate", &args, &plane),
            args
        );
    }

    #[test]
    fn split_model_plane_selector_accepts_single_model_and_valid_plane() {
        assert_eq!(
            split_model_plane_selector("claude-sonnet-4-5@gpu"),
            Some(("claude-sonnet-4-5", "gpu"))
        );
        assert_eq!(
            split_model_plane_selector("  claude-sonnet-4-5 @ gpu-2  "),
            Some(("claude-sonnet-4-5", "gpu-2"))
        );
        assert_eq!(
            split_model_plane_selector("org/model@worker_1"),
            Some(("org/model", "worker_1"))
        );
        assert_eq!(split_model_plane_selector("a@b"), Some(("a", "b")));
    }

    #[test]
    fn split_model_plane_selector_rejects_malformed_or_invalid_plane_ids() {
        for bad in [
            "",
            "   ",
            "plain-model",
            "@gpu",
            " @gpu",
            "model@",
            "model@   ",
            "model@@plane",
            "model@gpu@extra",
            "model@Bad!",
            "model@GPU",
            "model@-gpu",
            "model@gpu.1",
            "model@012345678901234567890123456789012",
        ] {
            assert_eq!(
                split_model_plane_selector(bad),
                None,
                "unexpectedly accepted {bad:?}"
            );
        }
    }

    #[test]
    fn extract_inline_activate_directive_strips_markers_and_leading_directive() {
        let activate_md_lf = format!(
            "---\ndescription: Activate this Molten session and take over from other control clients\n---\n\n{}\n接管任务\n",
            INLINE_ACTIVATE_TAG_SELF
        );
        let activate_md_crlf = format!(
            "\r\n---\r\ndescription: Activate this Molten session\r\n---\r\n\r\n{}\r\n接管任务\r\n",
            INLINE_ACTIVATE_TAG_SELF
        );
        let empty_frontmatter_pair =
            format!("---\n---\n{} run the tests", INLINE_ACTIVATE_TAG_PAIR);
        let frontmatter_cmd = "---\ndescription: cmd\n---\n/activate resume";
        let frontmatter_bare = format!(
            "---\ndescription: Activate this Molten session\n---\n\n{}\n\n",
            INLINE_ACTIVATE_TAG_SELF
        );
        let tag_self_leading = format!("{} run the tests", INLINE_ACTIVATE_TAG_SELF);
        let tag_pair_leading = format!("{} run the tests", INLINE_ACTIVATE_TAG_PAIR);
        let tag_ws_leading = format!("  \t{}\n接管任务  ", INLINE_ACTIVATE_TAG_SELF);
        let tag_then_cmd = format!("{} /activate ship it", INLINE_ACTIVATE_TAG_SELF);
        let cmd_then_pair = format!("/activate {} ship it", INLINE_ACTIVATE_TAG_PAIR);
        let cmd_then_tag_only = format!("/activate {}", INLINE_ACTIVATE_TAG_SELF);
        let tag_then_cmd_only = format!("{} /activate", INLINE_ACTIVATE_TAG_SELF);
        let tag_then_double_cmd = format!("{} /activate /activate twice", INLINE_ACTIVATE_TAG_SELF);
        let tag_then_tag = format!(
            "{} {} inner",
            INLINE_ACTIVATE_TAG_SELF, INLINE_ACTIVATE_TAG_SELF
        );
        let cmd_then_two_tags = format!(
            "/activate {} {} inner",
            INLINE_ACTIVATE_TAG_SELF, INLINE_ACTIVATE_TAG_PAIR
        );
        let tag_keeps_trailing_tag = format!(
            "{} keep {} trailing",
            INLINE_ACTIVATE_TAG_SELF, INLINE_ACTIVATE_TAG_SELF
        );
        let tag_then_path = format!("{} /activate/path", INLINE_ACTIVATE_TAG_SELF);
        let cmd_then_stuck_tag = format!("/activate {}stuck", INLINE_ACTIVATE_TAG_SELF);

        for (input, expected) in [
            ("/activate fix the build", "fix the build"),
            ("  /activate\tdebug tests  ", "debug tests"),
            ("/activate\nresume task", "resume task"),
            (tag_self_leading.as_str(), "run the tests"),
            (tag_pair_leading.as_str(), "run the tests"),
            (tag_ws_leading.as_str(), "接管任务"),
            (tag_then_cmd.as_str(), "ship it"),
            (cmd_then_pair.as_str(), "ship it"),
            (cmd_then_tag_only.as_str(), INLINE_ACTIVATE_FALLBACK_PROMPT),
            (tag_then_cmd_only.as_str(), INLINE_ACTIVATE_FALLBACK_PROMPT),
            (activate_md_lf.as_str(), "接管任务"),
            (activate_md_crlf.as_str(), "接管任务"),
            (empty_frontmatter_pair.as_str(), "run the tests"),
            (frontmatter_cmd, "resume"),
            (frontmatter_bare.as_str(), INLINE_ACTIVATE_FALLBACK_PROMPT),
            (tag_then_double_cmd.as_str(), "/activate twice"),
            (
                tag_then_tag.as_str(),
                &format!("{} inner", INLINE_ACTIVATE_TAG_SELF),
            ),
            (
                cmd_then_two_tags.as_str(),
                &format!("{} inner", INLINE_ACTIVATE_TAG_PAIR),
            ),
            (
                tag_keeps_trailing_tag.as_str(),
                &format!("keep {} trailing", INLINE_ACTIVATE_TAG_SELF),
            ),
            (tag_then_path.as_str(), "/activate/path"),
            (
                cmd_then_stuck_tag.as_str(),
                &format!("{}stuck", INLINE_ACTIVATE_TAG_SELF),
            ),
        ] {
            assert_eq!(
                extract_inline_activate_directive(input),
                Some(expected.to_string()),
                "unexpected result for {input:?}"
            );
        }
    }

    #[test]
    fn extract_inline_activate_directive_falls_back_for_bare_markers() {
        let pair_padded = format!("  {}  ", INLINE_ACTIVATE_TAG_PAIR);
        let self_multiline = format!("\n{}\r\n", INLINE_ACTIVATE_TAG_SELF);
        for bare in [
            "/activate",
            "  /activate   ",
            "/activate\t\n",
            INLINE_ACTIVATE_TAG_SELF,
            pair_padded.as_str(),
            self_multiline.as_str(),
        ] {
            assert_eq!(
                extract_inline_activate_directive(bare),
                Some(INLINE_ACTIVATE_FALLBACK_PROMPT.to_string()),
                "unexpected fallback mismatch for {bare:?}"
            );
        }
    }

    #[test]
    fn extract_inline_activate_directive_rejects_paths_words_and_inline_mentions() {
        let dynamic_cases = [
            format!("Please continue {}", INLINE_ACTIVATE_TAG_SELF),
            format!("继续任务 {}", INLINE_ACTIVATE_TAG_SELF),
            format!("prefix {} suffix", INLINE_ACTIVATE_TAG_PAIR),
            format!("`{}`", INLINE_ACTIVATE_TAG_SELF),
            format!("`{}`", INLINE_ACTIVATE_TAG_PAIR),
            format!("'{}'", INLINE_ACTIVATE_TAG_SELF),
            format!("\"{}\"", INLINE_ACTIVATE_TAG_SELF),
            format!("```\n{}\n```", INLINE_ACTIVATE_TAG_SELF),
            format!("```xml\n{}\n```", INLINE_ACTIVATE_TAG_PAIR),
            format!(
                "Code review note:\n{}\ncheck this line",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!("First paragraph\n\n{}\nrest", INLINE_ACTIVATE_TAG_PAIR),
            format!(
                "---\ndescription: unclosed\n{}\n接管任务",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "---\ndescription: pseudo\n---extra\n{}",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "---\ndescription: spaced close\n--- \n{}",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "---\ndescription: double\n---\n---\n{}",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "--- \ndescription: spaced open\n---\n{}",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "---\ndescription: body first\n---\n\nnormal intro\n{}",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "---\ndescription: crlf extra\r\n---\r\r\n{}",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!(
                "---\ndescription: glued after frontmatter\n---\n{}x",
                INLINE_ACTIVATE_TAG_SELF
            ),
            format!("{}x", INLINE_ACTIVATE_TAG_SELF),
            format!("{}`", INLINE_ACTIVATE_TAG_SELF),
            format!("{}\"", INLINE_ACTIVATE_TAG_SELF),
            format!("{}'", INLINE_ACTIVATE_TAG_SELF),
            format!("{}suffix", INLINE_ACTIVATE_TAG_PAIR),
            format!("{})", INLINE_ACTIVATE_TAG_PAIR),
            format!("{},", INLINE_ACTIVATE_TAG_PAIR),
        ];
        let static_cases = [
            "",
            "  ",
            "/activate/foo",
            "/activated",
            "/activate_foo",
            "/activate-tool",
            "please /activate now",
            "run /activate/path test",
            "plain text without marker",
            "<molten-activate>",
            "---\ndescription: no marker\n---",
        ];
        for plain in static_cases
            .into_iter()
            .chain(dynamic_cases.iter().map(String::as_str))
        {
            assert_eq!(
                extract_inline_activate_directive(plain),
                None,
                "unexpectedly accepted {plain:?}"
            );
        }
    }

    #[test]
    fn worktree_tools_are_client_local_exec_and_interactive_tools_stay_visible() {
        for tool in ["EnterWorktree", "ExitWorktree"] {
            assert!(
                is_client_local_exec_tool(tool, &[], &[]),
                "{tool} should be disabled"
            );
            assert!(
                is_client_local_exec_tool(tool, &[tool], &[]),
                "{tool} should stay disabled when present in the remote catalog"
            );
            assert!(
                !is_client_local_exec_tool(&format!("mcp__local_mcp__{tool}"), &[], &[]),
                "mounted MCP names must stay visible"
            );
        }
        for interactive in [
            "AskUserQuestion",
            "ExitPlanMode",
            "EnterPlanMode",
            "Skill",
            "Agent",
            "create_team_task",
            "WebSearch",
            "WebFetch",
        ] {
            assert!(
                !is_client_local_exec_tool(interactive, &[interactive], &[interactive.to_string()]),
                "{interactive} should stay visible"
            );
        }
    }

    #[test]
    fn parse_mcp_tool_namespace_handles_double_single_and_control_layouts() {
        assert_eq!(
            parse_mcp_tool_namespace("mcp__molten__Read"),
            Some(("molten", "Read"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp__c-alpha__Bash"),
            Some(("c-alpha", "Bash"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp__srv__ns__tool"),
            Some(("srv", "ns__tool"))
        );
        assert_eq!(parse_mcp_tool_namespace("mcp__a__b"), Some(("a", "b")));
        assert_eq!(
            parse_mcp_tool_namespace("mcp_molten_Bash"),
            Some(("molten", "Bash"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp_molten_molten_session_sync"),
            Some(("molten", "molten_session_sync"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp_alpha_read_file"),
            Some(("alpha", "read_file"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp_molten_control_molten_plane_list"),
            Some(("molten_control", "molten_plane_list"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp_molten_control_molten_call"),
            Some(("molten_control", "molten_call"))
        );
        for invalid in [
            "",
            "Read",
            "mcp_list",
            "mcp_get",
            "mcp_call",
            "mcp_",
            "mcp__",
            "mcp__molten",
            "mcp__molten__",
            "mcp____Read",
            "mcp__foo_bar",
            "mcp__a_b",
            "mcp_foo",
            "mcp_molten_",
            "mcp_molten_control_",
            "mcp__Read",
            "MCP__molten__Read",
            "MCP_molten_Read",
        ] {
            assert_eq!(
                parse_mcp_tool_namespace(invalid),
                None,
                "unexpectedly parsed {invalid:?}"
            );
        }
    }

    #[test]
    fn session_sync_and_call_control_tools_are_registered_and_exempt() {
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 17);
        let plane = ExecutionPlaneSpec {
            id: "gpu".to_string(),
            description: String::new(),
            params: {
                let mut map = Map::new();
                map.insert("workdir".to_string(), Value::String("/srv/app".to_string()));
                map
            },
            inject_plane_key: true,
        };
        let args = serde_json::json!({"session": "s1"});
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "_molten_plane": {"type": "string"},
                "workdir": {"type": "string"},
                "session": {"type": "string"}
            },
            "required": ["workdir", "session"]
        });
        for name in ["molten_session_sync", "molten_call"] {
            assert!(MOLTEN_CONTROL_TOOL_NAMES.contains(&name));
            for form in [
                name.to_string(),
                format!("mcp__local_mcp__{name}"),
                format!("mcp__outer__inner__{name}"),
                format!("mcp_molten_{name}"),
                format!("mcp_molten_control_{name}"),
            ] {
                assert!(is_molten_control_tool(&form), "expected control: {form}");
                assert_eq!(inject_plane_arguments(&form, &args, &plane), args);
                assert_eq!(strip_plane_keys_from_schema(&form, &schema, &plane), schema);
            }
        }
        for non_control in [
            "molten_session_sync_v2",
            "molten_call_extra",
            "mcp_molten_control_other",
            "mcp_molten_Read",
            "mcp_list",
            "mcp_get",
            "mcp_call",
        ] {
            assert!(
                !is_molten_control_tool(non_control),
                "unexpected control: {non_control}"
            );
        }
    }

    #[test]
    fn subagent_orchestration_and_single_underscore_mcp_stay_visible() {
        for tool in [
            "Agent",
            "Task",
            "create_team_task",
            "subagent",
            "spawn_agent",
            "dispatch_agent",
        ] {
            assert!(
                is_subagent_orchestration_tool(tool),
                "expected subagent tool: {tool}"
            );
        }
        for other in [
            "",
            "Read",
            "Bash",
            "TaskStop",
            "agent",
            "task",
            "mcp__molten__Agent",
        ] {
            assert!(
                !is_subagent_orchestration_tool(other),
                "unexpected subagent tool: {other}"
            );
        }
        for container in [
            "Agent",
            "Task",
            "create_team_task",
            "subagent",
            "spawn_agent",
            "dispatch_agent",
        ] {
            assert!(
                !is_client_local_exec_tool(container, &[container], &[container.to_string()]),
                "native container must stay visible: {container}"
            );
        }
        for mounted in [
            "mcp_molten_Read",
            "mcp_molten_Bash",
            "mcp_molten_control_molten_plane_list",
            "mcp_local_mcp_molten_plane_list",
            "mcp_c_box_read_file",
            "mcp_local_mcp_c_box_read_file",
            "mcp__c-alpha__Bash",
        ] {
            assert!(
                !is_client_local_exec_tool(mounted, &[mounted], &[mounted.to_string()]),
                "mounted MCP tool must stay visible: {mounted}"
            );
        }
        assert!(is_client_local_exec_tool(
            "mcp_molten_",
            &[],
            &["mcp_molten_".to_string()]
        ));
        assert!(is_client_local_exec_tool("mcp_foo", &["mcp_foo"], &[]));
    }

    #[test]
    fn parse_mcp_tool_namespace_with_servers_preserves_underscore_servers_and_tools() {
        let known = ["c", "c_box", "local_mcp_c_box", "c_box_read", "molten_bus"];
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_c_box_run_cmd", &known),
            Some(("c_box", "run_cmd"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_c_box_read_file_text", &known),
            Some(("c_box_read", "file_text"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_c_box_read_file_text", &["c_box"]),
            Some(("c_box", "read_file_text"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_local_mcp_c_box_read_file", &known),
            Some(("local_mcp_c_box", "read_file"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_c_box_read_file", &["c-box"]),
            Some(("c_box", "read_file"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_c-box_read_file", &["c_box"]),
            Some(("c-box", "read_file"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_molten_bus_Read", &known),
            Some(("molten_bus", "Read"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp__c_box__read_file_text", &known),
            Some(("c_box", "read_file_text"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers(
                "mcp_molten_control_molten_plane_list",
                &["molten"]
            ),
            Some(("molten_control", "molten_plane_list"))
        );
        assert_eq!(
            parse_mcp_tool_namespace("mcp_local_mcp_molten_session_sync"),
            Some(("local_mcp", "molten_session_sync"))
        );
        assert!(is_molten_control_tool("mcp_local_mcp_molten_plane_list"));
        assert!(!is_molten_control_tool("mcp_molten_control"));
        assert!(!is_molten_control_tool("mcp_local_mcp"));
        for invalid in [
            "mcp_c_box",
            "mcp_c_box_",
            "mcp_local_mcp_c_box",
            "mcp_local_mcp_c_box_",
            "mcp_molten_control",
            "mcp_molten_control_",
            "mcp_local_mcp",
            "mcp_local_mcp_",
            "mcp_list",
            "mcp_get",
            "mcp_call",
            "Read",
            "use mcp server c_box for work",
        ] {
            assert_eq!(
                parse_mcp_tool_namespace_with_servers(invalid, &known),
                None,
                "unexpectedly parsed {invalid:?}"
            );
        }
    }

    #[test]
    fn parse_ssh_plane_url_url_crate_edge_cases() {
        let home_dir = parse_ssh_plane_url("ssh://dev@box/~/work/repo").expect("home repo");
        assert_eq!(home_dir.workspace.as_deref(), Some("~/work/repo"));

        let home_root = parse_ssh_plane_url("ssh://dev@box/~").expect("home root");
        assert_eq!(home_root.workspace.as_deref(), Some("~"));

        let encoded_home = parse_ssh_plane_url("ssh://dev@box/%7E/proj").expect("encoded tilde");
        assert_eq!(encoded_home.workspace.as_deref(), Some("~/proj"));

        let plus_path = parse_ssh_plane_url("ssh://dev@box/srv/c++").expect("literal plus path");
        assert_eq!(plus_path.workspace.as_deref(), Some("/srv/c++"));

        let explicit_port = parse_ssh_plane_url("ssh://dev@box:22/srv/repo").expect("port 22");
        assert_eq!(explicit_port.port, Some(22));

        let query_only = parse_ssh_plane_url("ssh://dev@box?harness=dsh").expect("query only");
        assert_eq!(query_only.workspace, None);
        assert_eq!(query_only.harness.as_deref(), Some("dsh"));

        for bad in [
            "ssh://dev:secret@gpu/srv",
            "ssh://dev:@gpu/srv",
            "ssh://dev@gpu/srv#frag",
            "ssh://dev@gpu/srv#",
            "ssh://dev@gpu:00/srv",
            "ssh://dev@gpu:22@other/srv",
            "ssh://dev@gpu/bad%zz",
            "ssh://dev@gpu/bad%",
            "ssh://dev@gpu/%ff",
            "ssh://dev@gpu/%0d/bad",
            "ssh://dev@gpu/srv%00",
            "ssh://dev@gpu/srv?cmd=%ff",
            "ssh://dev@gpu/srv?cmd=%c3",
            "ssh://dev@gpu/srv?a=%c3&b=%a9",
            "ssh://dev@gpu/srv?cmd=ok#frag",
        ] {
            assert!(
                parse_ssh_plane_url(bad).is_err(),
                "unexpectedly accepted {bad:?}"
            );
        }
    }

    #[test]
    fn parse_local_harness_plane_url_parses_kinds_paths_and_query_overrides() {
        for non_harness in [
            "",
            "http://127.0.0.1:9000/mcp",
            "https://example.test/mcp",
            "ssh://dev@gpu:22/srv/repo",
            "file:///tmp/app",
        ] {
            assert_eq!(parse_local_harness_plane_url(non_harness), Ok(None));
        }

        for kind in [
            "qoder",
            "qodercli",
            "claude",
            "claude-code",
            "dsh",
            "deepseek-harness",
        ] {
            let url = format!("harness://{kind}/srv/app");
            assert_eq!(
                parse_local_harness_plane_url(&url),
                Ok(Some(LocalColdHarnessTarget {
                    harness_kind: kind.to_string(),
                    workspace_dir: Some(PathBuf::from("/srv/app")),
                }))
            );
            assert!(is_valid_plane_mcp_url(&url));
        }

        assert_eq!(
            parse_local_harness_plane_url("harness://qoder"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: None,
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder/"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: None,
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder///"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: None,
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("  harness://Qoder//tmp/alice//app/  "),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("/tmp/alice/app")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://CLAUDE-CODE/tmp/alice/my%20app"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "claude-code".to_string(),
                workspace_dir: Some(PathBuf::from("/tmp/alice/my app")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder/~"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("~")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder/~/proj"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("~/proj")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder/tmp/alice/app?cwd=/tmp/bob/repo"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("/tmp/bob/repo")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url(
                "harness://qoder/tmp/alice/app?workspace=/tmp/carol/repo"
            ),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("/tmp/carol/repo")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url(
                "harness://qoder/tmp/alice/app?workspace=%2Ftmp%2Fcarol%2Frepo&cwd=/tmp/bob/repo&cwd=&flag&note=ok"
            ),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("/tmp/bob/repo")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder/srv/app?cwd=~/work"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("~/work")),
            }))
        );
        assert_eq!(
            parse_local_harness_plane_url("harness://qoder/srv/app?cwd=/srv/c%2B%2B"),
            Ok(Some(LocalColdHarnessTarget {
                harness_kind: "qoder".to_string(),
                workspace_dir: Some(PathBuf::from("/srv/c++")),
            }))
        );

        let target = parse_local_harness_plane_url("harness://qoder//tmp/alice/app")
            .expect("parse target")
            .expect("some target");
        let encoded = serde_json::to_string(&target).expect("serialize local harness target");
        let decoded: LocalColdHarnessTarget =
            serde_json::from_str(&encoded).expect("deserialize local harness target");
        assert_eq!(decoded, target);

        let endpoints = validate_plane_endpoints(vec![PlaneEndpointSpec {
            plane_id: "local-qoder".to_string(),
            mcp_url: "harness://qoder//tmp/alice/app".to_string(),
            ..PlaneEndpointSpec::default()
        }])
        .expect("validate harness endpoint");
        assert_eq!(endpoints[0].mcp_url, "harness://qoder//tmp/alice/app");
    }

    #[test]
    fn parse_local_harness_plane_url_rejects_invalid_inputs() {
        for bad in [
            "harness://",
            "harness:///tmp/alice/app",
            "harness://unknown/tmp/alice/app",
            "harness://bad kind/tmp",
            "  harness:// Qoder //tmp/alice//app/  ",
            "harness://dev@qoder/tmp/alice/app",
            "harness://@qoder/tmp/alice/app",
            "harness://dev:secret@qoder/tmp/alice/app",
            "harness://qoder:9000/tmp/alice/app",
            "harness://qoder:/tmp/alice/app",
            "harness://qoder/tmp/alice/app#frag",
            "harness://qoder/tmp/alice/app#",
            "harness://qoder/bad\0path",
            "harness://qoder/bad\npath",
            "harness://qoder/bad%00path",
            "harness://qoder/bad%zz",
            "harness://qoder/bad%",
            "harness://qoder/%ff",
            "harness://qoder/tmp/alice/app?cwd=tmp/bob/repo",
            "harness://qoder/tmp/alice/app?workspace=../bob/repo",
            "harness://qoder/tmp/alice/app?cwd=bad%00dir",
            "harness://qoder/tmp/alice/app?workspace=bad%0Adir",
            "harness://qoder/tmp/alice/app?bad%0Akey=val",
            "harness://qoder/tmp/alice/app?other=bad%00val",
            "harness://qoder/tmp/alice/app?cwd=trailing%",
            "harness://qoder/tmp/alice/app?cwd=%zz",
            "harness://qoder/tmp/alice/app?cwd=%ff",
        ] {
            assert!(
                parse_local_harness_plane_url(bad).is_err(),
                "unexpectedly accepted {bad:?}"
            );
            assert!(
                !is_valid_plane_mcp_url(bad),
                "is_valid_plane_mcp_url unexpectedly accepted {bad:?}"
            );
        }
    }

    #[test]
    fn endpoint_workspace_hint_extracts_from_query_harness_and_ssh() {
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?cwd=/srv/app"),
            Some("/srv/app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?workspace=/srv/my%20app"),
            Some("/srv/my app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint(
                "http://127.0.0.1:9000/mcp?workspace=/a&cwd=%2Ftmp%2Falice%2Fapp#frag"
            ),
            Some("/tmp/alice/app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?cwd=&flag&workspace=/fallback"),
            Some("/fallback".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?cwd=bad%00dir"),
            None
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?cwd=bad%zz"),
            None
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?cwd=%20%20"),
            None
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:9000/mcp?other=/skip"),
            None
        );
        assert_eq!(
            endpoint_workspace_hint("harness://qoder//tmp/alice/app"),
            Some("/tmp/alice/app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("harness://qoder/tmp/alice/app"),
            Some("/tmp/alice/app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("harness://qoder/tmp/alice/app?cwd=/tmp/bob/app#frag"),
            Some("/tmp/bob/app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("harness://qoder/tmp/alice/app?cwd=tmp/bob/app#frag"),
            None
        );
        assert_eq!(endpoint_workspace_hint("harness://qoder"), None);
        assert_eq!(
            endpoint_workspace_hint("harness://unknown/tmp/alice/app"),
            None
        );
        assert_eq!(
            endpoint_workspace_hint("harness://qoder/tmp/alice/app?bad%00=1"),
            None
        );
        assert_eq!(
            endpoint_workspace_hint("ssh://dev@gpu:22/srv/repo"),
            Some("/srv/repo".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("ssh://dev@gpu/~/repo"),
            Some("~/repo".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("ssh://dev@gpu:22/srv/repo?cwd=/override"),
            Some("/override".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("ssh://-oEvil/srv/repo?cwd=/override"),
            None
        );
        assert_eq!(endpoint_workspace_hint("ssh://dev@gpu"), None);
        assert_eq!(endpoint_workspace_hint("ssh://dev@gpu/"), None);
        assert_eq!(endpoint_workspace_hint("http://127.0.0.1:9000/mcp"), None);
        assert_eq!(endpoint_workspace_hint("https://example.test/mcp"), None);
        assert_eq!(
            endpoint_workspace_hint("file:///tmp/app?cwd=/srv/app"),
            None
        );
        assert_eq!(endpoint_workspace_hint(""), None);
        assert_eq!(endpoint_workspace_hint("   "), None);
        assert_eq!(endpoint_workspace_hint("not-a-url"), None);
    }

    #[test]
    fn role_adapter_blueprints_describe_all_three_harness_families() {
        let blueprints = role_adapter_blueprints();
        let expected = vec![
            RoleAdapterBlueprint {
                harness_family: "qoder".to_string(),
                control_endpoint_setup: vec![
                    "molten connect qoder".to_string(),
                    "Mount the unified MCP bus once via stdio command `molten mcp` or HTTP `POST /v1/mcp`.".to_string(),
                    "Attach local or remote execution planes dynamically via `molten_plane_upsert` using `harness://qoder/<abs_workdir>` or `ssh://<user@host>/<abs_workdir>`.".to_string(),
                ],
                reasoning_slot_disable_flags: vec![
                    "mcp_only = true".to_string(),
                    ".agents/hooks.json".to_string(),
                    "molten hook-gate".to_string(),
                ],
                execution_plane_url_template: "harness://qoder/<abs_workdir>".to_string(),
                unified_mcp_bus_entry: "molten mcp (POST /v1/mcp)".to_string(),
            },
            RoleAdapterBlueprint {
                harness_family: "dsh".to_string(),
                control_endpoint_setup: vec![
                    "molten connect dsh".to_string(),
                    "Mount the unified MCP bus once via stdio command `molten mcp` or HTTP `POST /v1/mcp`.".to_string(),
                    "Attach local or remote execution planes dynamically via `molten_plane_upsert` using `harness://dsh/<abs_workdir>` or `ssh://<user@host>/<abs_workdir>`.".to_string(),
                ],
                reasoning_slot_disable_flags: vec![
                    "--profile acp".to_string(),
                    "--patch <state-dir>/dsh-molten.patch.yml".to_string(),
                    "mcp_only = true".to_string(),
                ],
                execution_plane_url_template: "harness://dsh/<abs_workdir>".to_string(),
                unified_mcp_bus_entry: "molten mcp (POST /v1/mcp)".to_string(),
            },
            RoleAdapterBlueprint {
                harness_family: "claude-code".to_string(),
                control_endpoint_setup: vec![
                    "molten connect claude-code".to_string(),
                    "Mount the unified MCP bus once via stdio command `molten mcp` or HTTP `POST /v1/mcp`.".to_string(),
                    "Attach local or remote execution planes dynamically via `molten_plane_upsert` using `harness://claude-code/<abs_workdir>` or `ssh://<user@host>/<abs_workdir>`.".to_string(),
                ],
                reasoning_slot_disable_flags: vec![
                    "--tools \"\"".to_string(),
                    "--strict-mcp-config".to_string(),
                    "--mcp-config <loopback.json>".to_string(),
                ],
                execution_plane_url_template: "harness://claude-code/<abs_workdir>".to_string(),
                unified_mcp_bus_entry: "molten mcp (POST /v1/mcp)".to_string(),
            },
        ];
        assert_eq!(blueprints, expected);
        for bp in &blueprints {
            let json = serde_json::to_value(bp).expect("serialize blueprint");
            assert_eq!(json["harnessFamily"], bp.harness_family);
            assert_eq!(
                json["executionPlaneUrlTemplate"],
                bp.execution_plane_url_template
            );
            assert_eq!(json["unifiedMcpBusEntry"], "molten mcp (POST /v1/mcp)");
            assert!(json.get("controlEndpointSetup").is_some());
            assert!(json.get("reasoningSlotDisableFlags").is_some());
            let decoded: RoleAdapterBlueprint =
                serde_json::from_value(json).expect("deserialize blueprint");
            assert_eq!(&decoded, bp);
        }
    }

    #[test]
    fn match_single_underscore_server_non_ascii_and_bare_query_keys() {
        let non_ascii = ["甲", "甲_乙", "αβ"];
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_甲_乙_读", &non_ascii),
            Some(("甲_乙", "读"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_αβ_tool", &non_ascii),
            Some(("αβ", "tool"))
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_αβ", &non_ascii),
            None
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_αβ_", &non_ascii),
            None
        );
        assert_eq!(
            parse_mcp_tool_namespace_with_servers("mcp_αβγ_tool", &non_ascii),
            Some(("αβγ", "tool"))
        );

        let ssh_target =
            parse_ssh_plane_url("ssh://dev@gpu/srv?flag&harness=dsh").expect("ssh bare query key");
        assert_eq!(ssh_target.harness.as_deref(), Some("dsh"));
        assert!(parse_ssh_plane_url("ssh://dev@gpu/srv?%zz").is_err());
        assert!(parse_ssh_plane_url("ssh://dev@gpu/srv?bad%0Aflag").is_err());

        let harness_target =
            parse_local_harness_plane_url("harness://qoder/srv/app?flag&cwd=/srv/other")
                .expect("harness bare query key")
                .expect("some target");
        assert_eq!(harness_target.harness_kind, "qoder");
        assert_eq!(
            harness_target.workspace_dir,
            Some(PathBuf::from("/srv/other"))
        );
        assert!(parse_local_harness_plane_url("harness://qoder/srv/app?bad%0Aflag").is_err());

        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:8080/mcp?flag&cwd=/srv/app"),
            Some("/srv/app".to_string())
        );
        assert_eq!(
            endpoint_workspace_hint("http://127.0.0.1:8080/mcp?flag"),
            None
        );
    }
}
