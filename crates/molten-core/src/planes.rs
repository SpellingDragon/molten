use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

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
pub const SESSION_PLANES_FILE: &str = "session_planes.json";

/// South-bound control-plane tools exempt from plane argument injection.
pub const MOLTEN_CONTROL_TOOL_NAMES: [&str; 15] = [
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
];

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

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

/// Recognizes an inline activation request and returns the prompt text after the activation
/// markers are stripped.
///
/// A request is recognized when `text` contains `<molten-activate/>` or
/// `<molten-activate></molten-activate>` anywhere, or when `text.trim_start()` begins with the
/// `/activate` directive followed by whitespace or the end of input (`/activate/path` and
/// `/activated` are not directives). Returns `None` when neither marker is present; an empty
/// remainder after stripping yields the fallback prompt `Continue from the current session state.`.
pub fn extract_inline_activate_directive(text: &str) -> Option<String> {
    let has_tag =
        text.contains(INLINE_ACTIVATE_TAG_SELF) || text.contains(INLINE_ACTIVATE_TAG_PAIR);
    let has_directive = activate_directive_remainder(text.trim_start()).is_some();
    if !has_tag && !has_directive {
        return None;
    }
    let without_tags = text
        .replace(INLINE_ACTIVATE_TAG_PAIR, "")
        .replace(INLINE_ACTIVATE_TAG_SELF, "");
    let head = without_tags.trim_start();
    let remainder = activate_directive_remainder(head).unwrap_or(head);
    let cleaned = remainder.trim();
    if cleaned.is_empty() {
        Some(INLINE_ACTIVATE_FALLBACK_PROMPT.to_string())
    } else {
        Some(cleaned.to_string())
    }
}

/// Recognizes control tools by name, including MCP server-prefixed forms like mcp__local_mcp__molten_plane_list.
pub fn is_molten_control_tool(name: &str) -> bool {
    let base = name.rsplit("__").next().unwrap_or(name);
    MOLTEN_CONTROL_TOOL_NAMES.contains(&base)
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
        || matches!(tool_name, "mcp_list" | "mcp_get" | "mcp_call")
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
                | "Agent"
                | "create_team_task"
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

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn percent_decode_component(raw: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(format!("invalid percent-encoding in {raw:?}"));
            }
            let Some(high) = hex_nibble(bytes[index + 1]) else {
                return Err(format!("invalid percent-encoding in {raw:?}"));
            };
            let Some(low) = hex_nibble(bytes[index + 2]) else {
                return Err(format!("invalid percent-encoding in {raw:?}"));
            };
            out.push((high << 4) | low);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| format!("percent-decoded value is not valid UTF-8: {raw:?}"))
}

fn is_valid_ssh_destination_part(part: &str) -> bool {
    !part.is_empty()
        && !part.starts_with('-')
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Parses `ssh://[user@]host[:port][/workspace_path][?harness=...&bin=...&cmd=...]` into an
/// [`SshPlaneTarget`], decoding `%XX` escapes in the path and query values.
///
/// Rejects empty hosts, whitespace or control characters, destinations starting with `-`
/// (ssh option injection), malformed hosts, and ports that are zero or non-numeric. A path of
/// `/` yields no workspace; paths beginning with `~/` stay relative to the remote home directory.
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
    let (before_query, query) = match rest.split_once('?') {
        Some((left, right)) => (left, Some(right)),
        None => (rest, None),
    };
    let (authority, raw_path) = match before_query.split_once('/') {
        Some((left, right)) => (left, Some(right)),
        None => (before_query, None),
    };
    if authority.is_empty() {
        return Err("ssh plane url is missing a destination host".to_string());
    }

    let (user, host_port) = match authority.split_once('@') {
        Some((user, host_port)) => {
            if host_port.contains('@') {
                return Err(format!(
                    "ssh plane url destination is malformed: {authority:?}"
                ));
            }
            (Some(user), host_port)
        }
        None => (None, authority),
    };
    if let Some(user) = user
        && !is_valid_ssh_destination_part(user)
    {
        return Err(format!("invalid ssh user in plane url: {user:?}"));
    }

    let (host, port) = match host_port.rsplit_once(':') {
        Some((host, raw_port)) => {
            if raw_port.is_empty() || !raw_port.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(format!("ssh plane url has an invalid port: {raw_port:?}"));
            }
            let port: u16 = raw_port
                .parse()
                .map_err(|_| format!("ssh plane url port is out of range: {raw_port:?}"))?;
            if port == 0 {
                return Err("ssh plane url port must not be zero".to_string());
            }
            (host, Some(port))
        }
        None => (host_port, None),
    };
    if !is_valid_ssh_destination_part(host) {
        return Err(format!("invalid ssh destination host: {host:?}"));
    }
    let destination = match user {
        Some(user) => format!("{user}@{host}"),
        None => host.to_string(),
    };
    if destination.starts_with('-') {
        return Err(format!(
            "ssh plane url destination must not start with '-': {destination:?}"
        ));
    }

    let workspace = match raw_path {
        None => None,
        Some(raw) => {
            let decoded = percent_decode_component(raw)?;
            if decoded.chars().any(char::is_control) {
                return Err("ssh plane url workspace path contains control characters".to_string());
            }
            let candidate = if decoded == "~" || decoded.starts_with("~/") {
                decoded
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
    if let Some(query) = query {
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (raw_key, raw_value) = match pair.split_once('=') {
                Some((key, value)) => (key, value),
                None => (pair, ""),
            };
            let key = percent_decode_component(raw_key)?;
            let value = percent_decode_component(raw_value)?;
            if key.chars().any(char::is_control) || value.chars().any(char::is_control) {
                return Err("ssh plane url query parameters contain control characters".to_string());
            }
            let trimmed = value.trim();
            let value = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
            match key.as_str() {
                "harness" => target.harness = value,
                "bin" => target.molten_bin = value,
                "cmd" => target.remote_cmd = value,
                _ => {}
            }
        }
    }
    Ok(target)
}

/// Returns true when `url` is a valid execution-plane MCP endpoint: an `http(s)://` URL or a
/// valid `ssh://` cold-wake target.
pub fn is_valid_plane_mcp_url(url: &str) -> bool {
    is_valid_http_mcp_url(url) || parse_ssh_plane_url(url).is_ok()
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

/// Persistent ledger of dynamic plane templates and per-session plane bindings,
/// stored as session_planes.json in the supplied state directory.
#[derive(Debug)]
pub struct SessionPlaneBindings {
    path: PathBuf,
    state: Mutex<PlaneBindingsFile>,
}

impl SessionPlaneBindings {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        let path = dir.as_ref().join(SESSION_PLANES_FILE);
        let state = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<PlaneBindingsFile>(&bytes).ok())
            .unwrap_or_default();
        Self {
            path,
            state: Mutex::new(state),
        }
    }

    pub fn upsert_template(&self, spec: &ExecutionPlaneSpec) -> io::Result<()> {
        let mut guard = self.lock()?;
        let mut next = guard.clone();
        match next.templates.iter_mut().find(|item| item.id == spec.id) {
            Some(slot) => *slot = spec.clone(),
            None => next.templates.push(spec.clone()),
        }
        self.persist(&next)?;
        *guard = next;
        Ok(())
    }

    pub fn delete_template(&self, id: &str) -> io::Result<bool> {
        let mut guard = self.lock()?;
        if !guard.templates.iter().any(|item| item.id == id) {
            return Ok(false);
        }
        let mut next = guard.clone();
        next.templates.retain(|item| item.id != id);
        self.persist(&next)?;
        *guard = next;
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
        let mut next = guard.clone();
        next.sessions
            .insert(session_id.to_string(), planes.to_vec());
        self.persist(&next)?;
        *guard = next;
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
        let mut next = guard.clone();
        next.sessions.remove(session_id);
        self.persist(&next)?;
        *guard = next;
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
        let mut next = guard.clone();
        next.workspaces
            .insert(normalized.clone(), plane.to_string());
        self.persist(&next)?;
        *guard = next;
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
        let mut next = guard.clone();
        next.workspaces.remove(&normalized);
        self.persist(&next)?;
        *guard = next;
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
        let mut next = guard.clone();
        next.default_plane = value;
        self.persist(&next)?;
        *guard = next;
        Ok(())
    }

    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, PlaneBindingsFile>> {
        self.state
            .lock()
            .map_err(|_| io::Error::other("session plane bindings lock poisoned"))
    }

    fn persist(&self, next: &PlaneBindingsFile) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(next)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        write_private_atomic(&self.path, &bytes)
    }
}

fn write_private_atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(SESSION_PLANES_FILE);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path.with_file_name(format!("{name}.{}.{stamp}.{seq}.tmp", std::process::id()));
    let write_res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        restrict_private(&tmp_path);
        file.write_all(data)?;
        file.flush()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    Ok(())
}

fn restrict_private(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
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
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 15);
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

        let file = dir.path().join(SESSION_PLANES_FILE);
        assert!(file.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&file).expect("metadata").permissions().mode();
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

        let legacy_dir = tempfile::tempdir().expect("legacy tempdir");
        fs::write(
            legacy_dir.path().join(SESSION_PLANES_FILE),
            r#"{"templates": [], "sessions": {"sess-1": []}}"#,
        )
        .expect("write legacy json");
        let legacy = SessionPlaneBindings::new(legacy_dir.path());
        assert!(legacy.workspace_bindings().is_empty());
        assert_eq!(legacy.default_plane(), None);
        assert_eq!(legacy.session_binding("sess-1"), Some(Vec::new()));
        legacy
            .set_default_plane(Some("alpha"))
            .expect("legacy set default");
        let after_default = fs::read_to_string(legacy_dir.path().join(SESSION_PLANES_FILE))
            .expect("read persisted json");
        assert!(after_default.contains("\"default_plane\": \"alpha\""));
        assert!(!after_default.contains("\"workspaces\""));
        legacy
            .set_workspace_binding("/proj/alpha", "alpha")
            .expect("legacy set workspace");
        let reopened_legacy = SessionPlaneBindings::new(legacy_dir.path());
        assert_eq!(
            reopened_legacy.workspace_bindings(),
            binding_map(&[("/proj/alpha", "alpha")])
        );
        assert_eq!(reopened_legacy.default_plane(), Some("alpha".to_string()));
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
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 15);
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
        assert_eq!(
            extract_inline_activate_directive("/activate fix the build"),
            Some("fix the build".to_string())
        );
        assert_eq!(
            extract_inline_activate_directive("  /activate\tdebug tests  "),
            Some("debug tests".to_string())
        );
        assert_eq!(
            extract_inline_activate_directive("/activate\nresume task"),
            Some("resume task".to_string())
        );
        assert_eq!(
            extract_inline_activate_directive("Please continue <molten-activate/>"),
            Some("Please continue".to_string())
        );
        assert_eq!(
            extract_inline_activate_directive("<molten-activate></molten-activate> run the tests"),
            Some("run the tests".to_string())
        );
        assert_eq!(
            extract_inline_activate_directive("<molten-activate/> /activate ship it"),
            Some("ship it".to_string())
        );
        assert_eq!(
            extract_inline_activate_directive("/activate <molten-activate/>"),
            Some("Continue from the current session state.".to_string())
        );
    }

    #[test]
    fn extract_inline_activate_directive_falls_back_for_bare_markers() {
        for bare in [
            "/activate",
            "  /activate   ",
            "/activate\t\n",
            "<molten-activate/>",
            "  <molten-activate></molten-activate>  ",
        ] {
            assert_eq!(
                extract_inline_activate_directive(bare),
                Some("Continue from the current session state.".to_string()),
                "unexpected fallback mismatch for {bare:?}"
            );
        }
    }

    #[test]
    fn extract_inline_activate_directive_rejects_paths_words_and_inline_mentions() {
        for plain in [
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
        ] {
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
}
