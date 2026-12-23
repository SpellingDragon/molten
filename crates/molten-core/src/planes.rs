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
pub const MOLTEN_PLANES_HEADER: &str = "x-molten-planes";
pub const MOLTEN_PLANES_JSON_HEADER: &str = "x-molten-planes-json";
pub const SESSION_PLANES_FILE: &str = "session_planes.json";

/// South-bound control-plane tools exempt from plane argument injection.
pub const MOLTEN_CONTROL_TOOL_NAMES: [&str; 8] = [
    "molten_plane_list",
    "molten_plane_upsert",
    "molten_plane_delete",
    "molten_session_list",
    "molten_session_bind_planes",
    "molten_vault_status",
    "molten_vault_add_pattern",
    "molten_vault_set_policy",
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

/// Remote HTTP MCP endpoint binding for an execution plane (kept separate from
/// `ExecutionPlaneSpec.params` so transport URLs are never injected into tool arguments).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
        if !is_valid_http_mcp_url(&mcp_url) {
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
