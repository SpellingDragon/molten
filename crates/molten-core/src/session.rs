use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

use rand::RngCore;
use regex::Regex;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::planes::{ExecutionPlaneSpec, planes_fingerprint};
use crate::store::{STATE_DB_FILENAME, StateDb, now_ms, state_db_path};

pub const MOLTEN_SESSION_HEADER: &str = "x-molten-session-id";
pub const SESSION_TRANSCRIPTS_FILE: &str = STATE_DB_FILENAME;
pub const SESSION_EVENTS_FILE: &str = STATE_DB_FILENAME;
pub const GRAFT_TOKEN_PREFIX: &str = "mgraft_";
pub const GRAFT_TOKEN_HEX_LEN: usize = 24;

const MAX_SYNC_BATCH_LIMIT: usize = 500;
const EXTERNAL_OPENING_MAX_CHARS: usize = 160;
const GRAFT_TOKEN_TTL_MS: i64 = 15 * 60 * 1000;
const GRAFT_TOKEN_MAX_PENDING: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionAttachError {
    InvalidSessionId(String),
    Busy(String),
}

impl std::fmt::Display for SessionAttachError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidSessionId(id) => write!(f, "invalid session id: {id}"),
            Self::Busy(id) => write!(f, "session busy: {id}"),
        }
    }
}

impl std::error::Error for SessionAttachError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionSelectorError {
    InvalidSelector(String),
    NotFound(String),
    AmbiguousPrefix {
        prefix: String,
        candidates: Vec<String>,
    },
}

impl std::fmt::Display for SessionSelectorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidSelector(selector) => write!(f, "invalid session selector: {selector}"),
            Self::NotFound(selector) => write!(f, "session not found: {selector}"),
            Self::AmbiguousPrefix { prefix, candidates } => write!(
                f,
                "ambiguous session prefix: {prefix} (matches: {})",
                candidates.join(", ")
            ),
        }
    }
}

impl std::error::Error for SessionSelectorError {}

pub fn is_valid_attach_session_id(id: &str) -> bool {
    let sid = id.trim();
    if sid.is_empty() || sid.len() > 128 {
        return false;
    }
    if sid.contains('/') || sid.contains('\\') || sid.contains("..") {
        return false;
    }
    !sid.chars().any(|c| c.is_ascii_control())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchRecord {
    pub session_id: String,
    pub items: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_items: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub v: Option<u32>,
    pub chain: String,
    #[serde(default)]
    pub reply: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Value>,
    #[serde(default)]
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    pub at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions_fp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub control_plane_fp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub opening: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_session_fp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kept: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred_notices: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaneBindingRecord {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_session_fp: Option<String>,
    #[serde(default)]
    pub execution_planes: Vec<ExecutionPlaneSpec>,
    #[serde(default)]
    pub planes_fp: String,
    #[serde(default)]
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEventKind {
    UserTurn,
    AssistantTurn,
    ToolSuspend,
    PlaneToolExecution,
    TopologyBound,
    SessionPreempted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEvent {
    pub seq: u64,
    pub at: u64,
    pub kind: SessionEventKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plane_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subagent_session_id: Option<String>,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSyncBatch {
    pub session_id: String,
    pub since_seq: u64,
    pub latest_seq: u64,
    pub earliest_seq: u64,
    pub next_since_seq: u64,
    pub has_more: bool,
    pub truncated: bool,
    pub events: Vec<SessionEvent>,
}

#[derive(Debug, Clone)]
pub struct PendingSessionEvent {
    pub kind: SessionEventKind,
    pub plane_id: Option<String>,
    pub tool_name: Option<String>,
    pub is_error: Option<bool>,
    pub subagent_session_id: Option<String>,
    pub summary: String,
    pub payload: Option<Value>,
}

#[derive(Debug, Default, Clone)]
pub struct SessionTurnCommit {
    pub branch: Option<BranchRecord>,
    pub parent_session_id: Option<String>,
    pub transcript: Option<Vec<Value>>,
    pub workspace: Option<String>,
    pub event: Option<PendingSessionEvent>,
}

fn sqlite_io(err: rusqlite::Error) -> io::Error {
    io::Error::other(err)
}

fn json_io(err: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}

fn u64_to_i64(val: u64) -> i64 {
    val.min(i64::MAX as u64) as i64
}

fn i64_to_u64(val: i64) -> u64 {
    val.max(0) as u64
}

fn event_kind_str(kind: &SessionEventKind) -> &'static str {
    match kind {
        SessionEventKind::UserTurn => "user_turn",
        SessionEventKind::AssistantTurn => "assistant_turn",
        SessionEventKind::ToolSuspend => "tool_suspend",
        SessionEventKind::PlaneToolExecution => "plane_tool_execution",
        SessionEventKind::TopologyBound => "topology_bound",
        SessionEventKind::SessionPreempted => "session_preempted",
    }
}

fn random_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let encoded = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &encoded[0..8],
        &encoded[8..12],
        &encoded[12..16],
        &encoded[16..20],
        &encoded[20..32]
    )
}

fn truncate_opening_summary(hint: &str) -> Option<String> {
    let trimmed = hint.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.chars().take(EXTERNAL_OPENING_MAX_CHARS).collect())
}

const INTERNAL_PARENT_SESSION_FIELD: &str = "_moltenParentSessionId";

#[derive(Debug, Clone)]
struct StoredBranch {
    record: BranchRecord,
    parent_session_id: Option<String>,
}

impl StoredBranch {
    fn normalized_parent(&self) -> Option<&str> {
        self.parent_session_id
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty() && *p != self.record.session_id.trim())
    }
}

fn serialize_branch_json(branch: &StoredBranch) -> io::Result<String> {
    let Some(parent) = branch.normalized_parent() else {
        return serde_json::to_string(&branch.record).map_err(json_io);
    };
    let mut value = serde_json::to_value(&branch.record).map_err(json_io)?;
    if let Some(obj) = value.as_object_mut() {
        obj.insert(
            INTERNAL_PARENT_SESSION_FIELD.to_string(),
            Value::String(parent.to_string()),
        );
    }
    serde_json::to_string(&value).map_err(json_io)
}

fn deserialize_branch_json(raw: &str) -> Option<StoredBranch> {
    let mut value = serde_json::from_str::<Value>(raw).ok()?;
    let parent_session_id = value
        .as_object_mut()
        .and_then(|obj| obj.remove(INTERNAL_PARENT_SESSION_FIELD))
        .and_then(|v| match v {
            Value::String(s) => {
                let trimmed = s.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            }
            _ => None,
        });
    let record = serde_json::from_value::<BranchRecord>(value).ok()?;
    let parent_session_id = parent_session_id.filter(|p| p != record.session_id.trim());
    Some(StoredBranch {
        record,
        parent_session_id,
    })
}

fn insert_branch_tx(tx: &Transaction<'_>, branch: &BranchRecord) -> io::Result<()> {
    let record_json = serde_json::to_string(branch).map_err(json_io)?;
    tx.execute(
        "INSERT INTO session_branches (session_id, record_json) VALUES (?1, ?2)",
        params![&branch.session_id, &record_json],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

fn normalize_parent_session_id(
    branch_session_id: &str,
    parent_session_id: Option<&str>,
) -> Option<String> {
    parent_session_id
        .map(str::trim)
        .filter(|p| !p.is_empty() && *p != branch_session_id.trim())
        .map(ToOwned::to_owned)
}

fn prepare_branch_upsert(
    guard: &[StoredBranch],
    branch: BranchRecord,
    parent_session_id: Option<&str>,
) -> (String, Vec<StoredBranch>, bool) {
    let normalized_parent = normalize_parent_session_id(&branch.session_id, parent_session_id);
    let sid = branch.session_id.clone();
    let mut session_rows: Vec<StoredBranch> = guard
        .iter()
        .filter(|b| b.record.session_id == sid)
        .cloned()
        .collect();
    let updated_existing = if let Some(slot) = session_rows.first_mut() {
        slot.record = branch;
        if let Some(parent) = normalized_parent {
            slot.parent_session_id = Some(parent);
        }
        true
    } else {
        session_rows.push(StoredBranch {
            record: branch,
            parent_session_id: normalized_parent,
        });
        false
    };
    (sid, session_rows, updated_existing)
}

fn apply_branch_upsert(
    guard: &mut Vec<StoredBranch>,
    sid: &str,
    session_rows: Vec<StoredBranch>,
    updated_existing: bool,
) {
    let Some(first) = session_rows.into_iter().next() else {
        return;
    };
    if updated_existing {
        if let Some(slot) = guard.iter_mut().find(|b| b.record.session_id == sid) {
            *slot = first;
        }
    } else {
        guard.push(first);
    }
}

fn delete_session_branches_tx(tx: &Transaction<'_>, session_id: &str) -> io::Result<()> {
    tx.execute(
        "DELETE FROM session_branches WHERE session_id = ?1",
        params![session_id],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

fn upsert_session_branches_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    session_rows: &[StoredBranch],
) -> io::Result<()> {
    delete_session_branches_tx(tx, session_id)?;
    if session_rows.is_empty() {
        return Ok(());
    }
    let mut stmt = tx
        .prepare("INSERT INTO session_branches (session_id, record_json) VALUES (?1, ?2)")
        .map_err(sqlite_io)?;
    for branch in session_rows {
        let record_json = serialize_branch_json(branch)?;
        stmt.execute(params![&branch.record.session_id, &record_json])
            .map_err(sqlite_io)?;
    }
    Ok(())
}

fn upsert_session_plane_binding_tx(
    tx: &Transaction<'_>,
    binding: &PlaneBindingRecord,
) -> io::Result<()> {
    tx.execute(
        "DELETE FROM session_plane_bindings WHERE session_id = ?1",
        params![&binding.session_id],
    )
    .map_err(sqlite_io)?;
    let binding_json = serde_json::to_string(binding).map_err(json_io)?;
    tx.execute(
        "INSERT INTO session_plane_bindings (session_id, client_session_fp, binding_json)
         VALUES (?1, ?2, ?3)",
        params![
            &binding.session_id,
            binding.client_session_fp.as_deref(),
            &binding_json
        ],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

fn upsert_session_workspace_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    workspace: &str,
) -> io::Result<()> {
    tx.execute(
        "INSERT INTO session_workspaces (workspace_key, session_id)
         VALUES (?1, ?2)
         ON CONFLICT(workspace_key) DO UPDATE SET
             session_id = excluded.session_id",
        params![session_id, workspace],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

fn upsert_session_transcript_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    messages_json: &str,
    updated_at: i64,
) -> io::Result<()> {
    tx.execute(
        "INSERT INTO session_transcripts (session_id, messages_json, updated_at)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(session_id) DO UPDATE SET
             messages_json = excluded.messages_json,
             updated_at = excluded.updated_at",
        params![session_id, messages_json, updated_at],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

fn load_watermark_tx(tx: &Transaction<'_>, session_id: &str) -> io::Result<Option<u64>> {
    let raw: Option<i64> = tx
        .query_row(
            "SELECT high_watermark_seq FROM session_watermarks WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sqlite_io)?;
    Ok(raw.map(i64_to_u64))
}

fn load_session_events_tx(tx: &Transaction<'_>, session_id: &str) -> io::Result<Vec<SessionEvent>> {
    let mut stmt = tx
        .prepare(
            "SELECT event_json FROM session_events
             WHERE session_id = ?1
             ORDER BY seq ASC",
        )
        .map_err(sqlite_io)?;
    let rows = stmt
        .query_map(params![session_id], |row| row.get::<_, String>(0))
        .map_err(sqlite_io)?;
    let mut events = Vec::new();
    for raw in rows {
        let raw = raw.map_err(sqlite_io)?;
        if let Ok(event) = serde_json::from_str::<SessionEvent>(&raw) {
            events.push(event);
        }
    }
    Ok(events)
}

fn insert_session_event_row_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    event: &SessionEvent,
) -> io::Result<()> {
    let payload_json = event
        .payload
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(json_io)?;
    let event_json = serde_json::to_string(event).map_err(json_io)?;
    tx.execute(
        "INSERT INTO session_events (
            session_id, seq, at, kind, plane_id, tool_name, is_error,
            subagent_session_id, summary, payload_json, event_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            session_id,
            u64_to_i64(event.seq),
            u64_to_i64(event.at),
            event_kind_str(&event.kind),
            event.plane_id.as_deref(),
            event.tool_name.as_deref(),
            event.is_error.map(i64::from),
            event.subagent_session_id.as_deref(),
            &event.summary,
            payload_json.as_deref(),
            &event_json,
        ],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

fn upsert_watermark_tx(tx: &Transaction<'_>, session_id: &str, seq: u64) -> io::Result<()> {
    tx.execute(
        "INSERT INTO session_watermarks (session_id, high_watermark_seq)
         VALUES (?1, ?2)
         ON CONFLICT(session_id) DO UPDATE SET
             high_watermark_seq = MAX(high_watermark_seq, excluded.high_watermark_seq)",
        params![session_id, u64_to_i64(seq)],
    )
    .map_err(sqlite_io)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_session_event_tx(
    tx: &Transaction<'_>,
    session_id: &str,
    kind: SessionEventKind,
    plane_id: Option<String>,
    tool_name: Option<String>,
    is_error: Option<bool>,
    subagent_session_id: Option<String>,
    summary: String,
    payload: Option<Value>,
) -> io::Result<u64> {
    let wm = load_watermark_tx(tx, session_id)?.unwrap_or(0);
    let max_ev: Option<i64> = tx
        .query_row(
            "SELECT MAX(seq) FROM session_events WHERE session_id = ?1",
            params![session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sqlite_io)?
        .flatten();
    let latest = wm.max(max_ev.map_or(0, i64_to_u64));
    let seq = latest.saturating_add(1).max(1);
    let event = SessionEvent {
        seq,
        at: now_ms().max(0) as u64,
        kind,
        plane_id,
        tool_name,
        is_error,
        subagent_session_id,
        summary,
        payload,
    };
    insert_session_event_row_tx(tx, session_id, &event)?;
    upsert_watermark_tx(tx, session_id, seq)?;
    Ok(seq)
}

fn session_has_event_state_conn(conn: &Connection, session_id: &str) -> rusqlite::Result<bool> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM session_events WHERE session_id = ?1
             UNION ALL
             SELECT 1 FROM session_watermarks WHERE session_id = ?1
             LIMIT 1",
            params![session_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(exists.is_some())
}

enum BranchLookup {
    Exact(String),
    Fallback(Result<String, SessionSelectorError>),
}

fn resolve_event_session_id_conn(
    conn: &Connection,
    sel: &str,
    lookup: BranchLookup,
) -> rusqlite::Result<Result<String, SessionSelectorError>> {
    match lookup {
        BranchLookup::Exact(sid) => Ok(Ok(sid)),
        BranchLookup::Fallback(fallback) => {
            if !sel.eq_ignore_ascii_case("latest") && session_has_event_state_conn(conn, sel)? {
                Ok(Ok(sel.to_string()))
            } else {
                Ok(fallback)
            }
        }
    }
}

fn resolve_external_branch_candidate(
    branches: &[StoredBranch],
    selector_or_id: Option<&str>,
    opening_hint: &str,
) -> (String, Option<BranchRecord>) {
    let raw_sel = selector_or_id.map(str::trim).filter(|s| !s.is_empty());
    let session_id = match raw_sel {
        Some(sel) if !sel.eq_ignore_ascii_case("latest") => {
            match resolve_session_selector_locked(branches, sel) {
                Ok(record) => return (record.session_id, None),
                Err(SessionSelectorError::NotFound(_)) => sel.to_string(),
                Err(
                    SessionSelectorError::InvalidSelector(_)
                    | SessionSelectorError::AmbiguousPrefix { .. },
                ) => random_uuid_v4(),
            }
        }
        _ => {
            if let Some(latest) = latest_branch_locked(branches) {
                return (latest.session_id, None);
            }
            random_uuid_v4()
        }
    };
    let branch = new_external_branch(session_id.clone(), opening_hint);
    (session_id, Some(branch))
}

fn latest_branch_locked(branches: &[StoredBranch]) -> Option<BranchRecord> {
    let subagent_ids: HashSet<&str> = if branches.iter().any(|b| b.normalized_parent().is_some()) {
        branches
            .iter()
            .filter(|b| b.normalized_parent().is_some())
            .map(|b| b.record.session_id.trim())
            .filter(|sid| !sid.is_empty())
            .collect()
    } else {
        HashSet::new()
    };
    branches
        .iter()
        .filter(|b| {
            let sid = b.record.session_id.trim();
            !sid.is_empty() && !subagent_ids.contains(sid)
        })
        .max_by(|a, b| {
            a.record
                .at
                .cmp(&b.record.at)
                .then_with(|| a.record.items.cmp(&b.record.items))
                .then_with(|| a.record.session_id.cmp(&b.record.session_id))
        })
        .map(|b| b.record.clone())
}

fn resolve_session_selector_locked(
    branches: &[StoredBranch],
    selector: &str,
) -> Result<BranchRecord, SessionSelectorError> {
    let sel = selector.trim();
    if !is_valid_attach_session_id(sel) {
        return Err(SessionSelectorError::InvalidSelector(selector.to_string()));
    }
    if sel.eq_ignore_ascii_case("latest") {
        return latest_branch_locked(branches)
            .ok_or_else(|| SessionSelectorError::NotFound("latest".to_string()));
    }
    if let Some(found) = branches
        .iter()
        .map(|b| &b.record)
        .filter(|b| b.session_id == sel)
        .max_by(|a, b| a.at.cmp(&b.at).then_with(|| a.items.cmp(&b.items)))
    {
        return Ok(found.clone());
    }
    let mut matches: Vec<&str> = branches
        .iter()
        .filter(|b| b.record.session_id.starts_with(sel))
        .map(|b| b.record.session_id.as_str())
        .collect();
    matches.sort_unstable();
    matches.dedup();
    match matches.len() {
        0 => Err(SessionSelectorError::NotFound(sel.to_string())),
        1 => {
            let sid = matches[0];
            branches
                .iter()
                .map(|b| &b.record)
                .filter(|b| b.session_id == sid)
                .max_by(|a, b| a.at.cmp(&b.at).then_with(|| a.items.cmp(&b.items)))
                .cloned()
                .ok_or_else(|| SessionSelectorError::NotFound(sel.to_string()))
        }
        _ => Err(SessionSelectorError::AmbiguousPrefix {
            prefix: sel.to_string(),
            candidates: matches.into_iter().map(ToOwned::to_owned).collect(),
        }),
    }
}

fn new_external_branch(session_id: String, opening_hint: &str) -> BranchRecord {
    BranchRecord {
        session_id,
        items: 0,
        turn_items: Some(0),
        v: Some(2),
        chain: String::new(),
        reply: String::new(),
        usage: None,
        model: String::new(),
        backend: None,
        at: now_ms(),
        instructions_fp: None,
        control_plane_fp: None,
        opening: truncate_opening_summary(opening_hint),
        client_session_fp: None,
        kept: None,
        deferred_notices: None,
        archived_at: None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpillBlockMeta {
    pub id: String,
    pub bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpillBlockPage {
    pub id: String,
    pub offset: usize,
    pub next_offset: Option<usize>,
    pub total_bytes: usize,
    pub truncated: bool,
    pub content: String,
}

static SPILL_REF_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"spill-[A-Za-z0-9_-]+").expect("valid spill reference regex"));

fn is_valid_spill_block_id(block_id: &str) -> bool {
    let Some(suffix) = block_id.strip_prefix("spill-") else {
        return false;
    };
    !suffix.is_empty()
        && block_id.len() <= 256
        && block_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn collect_spill_refs(value: &Value, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    match value {
        Value::String(text) => {
            for m in SPILL_REF_RE.find_iter(text) {
                let id = m.as_str();
                if is_valid_spill_block_id(id) && seen.insert(id.to_string()) {
                    out.push(id.to_string());
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_spill_refs(item, seen, out);
            }
        }
        Value::Object(map) => {
            for val in map.values() {
                collect_spill_refs(val, seen, out);
            }
        }
        _ => {}
    }
}

pub fn read_archive(dir: &Path) -> Vec<BranchRecord> {
    if !state_db_path(dir).is_file() {
        return Vec::new();
    }
    let Ok(db) = StateDb::open(dir) else {
        return Vec::new();
    };
    let Ok(jsons) = db.load_archived_branch_jsons() else {
        return Vec::new();
    };
    jsons
        .into_iter()
        .filter_map(|raw| serde_json::from_str::<BranchRecord>(&raw).ok())
        .collect()
}

fn write_archive(dir: &Path, items: &[BranchRecord]) {
    let entries: Vec<(String, String)> = items
        .iter()
        .filter_map(|item| {
            serde_json::to_string(item)
                .ok()
                .map(|json| (item.session_id.clone(), json))
        })
        .collect();
    let Ok(db) = StateDb::open(dir) else {
        return;
    };
    let _ = db.replace_archived_branch_jsons(&entries);
}

static GRAFT_TOKEN_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
struct PendingGraftToken {
    session_id: String,
    issued_at_ms: i64,
    seq: u64,
}

fn generate_graft_token() -> String {
    let mut bytes = [0u8; GRAFT_TOKEN_HEX_LEN / 2];
    rand::thread_rng().fill_bytes(&mut bytes);
    format!("{GRAFT_TOKEN_PREFIX}{}", hex::encode(bytes))
}

fn prune_expired_graft_tokens(map: &mut HashMap<String, PendingGraftToken>, now: i64) {
    map.retain(|_, entry| now.saturating_sub(entry.issued_at_ms) < GRAFT_TOKEN_TTL_MS);
}

#[derive(Debug)]
pub struct BranchBook {
    dir: PathBuf,
    branches: Mutex<Vec<StoredBranch>>,
    workspaces: Mutex<BTreeMap<String, String>>,
    plane_bindings: Mutex<Vec<PlaneBindingRecord>>,
    transcripts: Mutex<BTreeMap<String, Vec<Value>>>,
    scope_grafts: Mutex<BTreeMap<String, String>>,
    pending_graft_tokens: Mutex<HashMap<String, PendingGraftToken>>,
}

impl BranchBook {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let mut loaded_branches = Vec::new();
        let mut loaded_workspaces = BTreeMap::new();
        let mut loaded_planes = Vec::new();
        let mut loaded_transcripts = BTreeMap::new();
        let mut loaded_grafts = BTreeMap::new();

        if state_db_path(&dir).is_file()
            && let Ok(db) = StateDb::open(&dir)
        {
            let _ = db.with_conn(|conn| {
                if let Ok(mut stmt) =
                    conn.prepare("SELECT record_json FROM session_branches ORDER BY ord ASC")
                    && let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0))
                {
                    for raw in rows.flatten() {
                        if let Some(rec) = deserialize_branch_json(&raw) {
                            loaded_branches.push(rec);
                        }
                    }
                }
                if let Ok(mut stmt) =
                    conn.prepare("SELECT workspace_key, session_id FROM session_workspaces")
                    && let Ok(rows) = stmt.query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                {
                    for (k, v) in rows.flatten() {
                        loaded_workspaces.insert(k, v);
                    }
                }
                if let Ok(mut stmt) =
                    conn.prepare("SELECT binding_json FROM session_plane_bindings ORDER BY ord ASC")
                    && let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0))
                {
                    for raw in rows.flatten() {
                        if let Ok(rec) = serde_json::from_str::<PlaneBindingRecord>(&raw) {
                            loaded_planes.push(rec);
                        }
                    }
                }
                if let Ok(mut stmt) =
                    conn.prepare("SELECT session_id, messages_json FROM session_transcripts")
                    && let Ok(rows) = stmt.query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                {
                    for (sid, raw) in rows.flatten() {
                        if let Ok(msgs) = serde_json::from_str::<Vec<Value>>(&raw) {
                            loaded_transcripts.insert(sid, msgs);
                        }
                    }
                }
                if let Ok(mut stmt) =
                    conn.prepare("SELECT client_scope, session_id FROM session_scope_grafts")
                    && let Ok(rows) = stmt.query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                {
                    for (scope, sid) in rows.flatten() {
                        loaded_grafts.insert(scope, sid);
                    }
                }
                Ok(())
            });
        }

        Self {
            dir,
            branches: Mutex::new(loaded_branches),
            workspaces: Mutex::new(loaded_workspaces),
            plane_bindings: Mutex::new(loaded_planes),
            transcripts: Mutex::new(loaded_transcripts),
            scope_grafts: Mutex::new(loaded_grafts),
            pending_graft_tokens: Mutex::new(HashMap::new()),
        }
    }

    pub fn resolve<FOwner, FBusy>(
        &self,
        chain: &[String],
        legacy_chain: &[String],
        client_session_fp: &str,
        active_owner_of: FOwner,
        is_busy: FBusy,
    ) -> Option<BranchRecord>
    where
        FOwner: Fn(&str) -> String,
        FBusy: Fn(&str) -> bool,
    {
        let guard = self.branches.lock().ok()?;
        let mut best: Option<BranchRecord> = None;
        let mut best_owned = false;

        for entry in guard.iter() {
            let b = &entry.record;
            let is_v2 = b.v == Some(2);
            let reference = if is_v2 { chain } else { legacy_chain };
            let at = if is_v2 { b.turn_items } else { Some(b.items) };
            let Some(pos) = at else {
                continue;
            };
            if pos >= reference.len() || reference[pos] != b.chain {
                continue;
            }
            let owner = b
                .client_session_fp
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| active_owner_of(&b.session_id));
            if !client_session_fp.is_empty() {
                if !owner.is_empty() && owner != client_session_fp {
                    continue;
                }
                if owner.is_empty() && is_busy(&b.session_id) {
                    continue;
                }
            }
            let owned = !client_session_fp.is_empty() && owner == client_session_fp;
            let better = match &best {
                None => true,
                Some(cur) => {
                    if owned != best_owned {
                        owned
                    } else {
                        b.items > cur.items || (b.items == cur.items && b.at > cur.at)
                    }
                }
            };
            if better {
                best = Some(b.clone());
                best_owned = owned;
            }
        }
        best
    }

    pub fn resolve_by_session_id<FBusy>(
        &self,
        session_id: &str,
        is_busy: FBusy,
    ) -> Result<Option<BranchRecord>, SessionAttachError>
    where
        FBusy: Fn(&str) -> bool,
    {
        let sid = session_id.trim();
        if !is_valid_attach_session_id(sid) {
            return Err(SessionAttachError::InvalidSessionId(session_id.to_string()));
        }
        let guard = match self.branches.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(SessionAttachError::Busy(sid.to_string())),
        };
        let Some(found) = guard.iter().find(|b| b.record.session_id == sid) else {
            return Ok(None);
        };
        if is_busy(sid) {
            return Err(SessionAttachError::Busy(sid.to_string()));
        }
        Ok(Some(found.record.clone()))
    }

    pub fn resolve_session_selector(
        &self,
        selector: &str,
    ) -> Result<BranchRecord, SessionSelectorError> {
        let sel = selector.trim();
        let guard = self
            .branches
            .lock()
            .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?;
        resolve_session_selector_locked(&guard, selector)
    }

    pub fn ensure_external_session(
        &self,
        selector_or_id: Option<&str>,
        opening_hint: &str,
    ) -> String {
        let Ok(mut guard) = self.branches.lock() else {
            let raw_sel = selector_or_id.map(str::trim).filter(|s| !s.is_empty());
            return raw_sel
                .filter(|s| !s.eq_ignore_ascii_case("latest") && is_valid_attach_session_id(s))
                .map(ToOwned::to_owned)
                .unwrap_or_else(random_uuid_v4);
        };
        let (session_id, maybe_new) =
            resolve_external_branch_candidate(&guard, selector_or_id, opening_hint);
        if let Some(branch) = maybe_new {
            let write_res = StateDb::open(&self.dir)
                .and_then(|db| db.with_tx_io(|tx| insert_branch_tx(tx, &branch)));
            if write_res.is_ok() {
                guard.push(StoredBranch {
                    record: branch,
                    parent_session_id: None,
                });
            }
        }
        session_id
    }

    #[allow(clippy::too_many_arguments)]
    pub fn append_session_event(
        &self,
        session_id: &str,
        kind: SessionEventKind,
        plane_id: Option<String>,
        tool_name: Option<String>,
        is_error: Option<bool>,
        subagent_session_id: Option<String>,
        summary: String,
        payload: Option<Value>,
    ) -> u64 {
        let sid = session_id.trim();
        if sid.is_empty() {
            return 0;
        }
        let Ok(db) = StateDb::open(&self.dir) else {
            return 0;
        };
        db.with_tx_io(|tx| {
            append_session_event_tx(
                tx,
                sid,
                kind,
                plane_id,
                tool_name,
                is_error,
                subagent_session_id,
                summary,
                payload,
            )
        })
        .unwrap_or(0)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_plane_tool_execution(
        &self,
        session_selector: Option<&str>,
        plane_id: &str,
        tool_name: &str,
        summary: &str,
        is_error: bool,
        subagent_session_id: Option<&str>,
        payload: Option<Value>,
    ) -> (String, u64) {
        let plane_opt = {
            let trimmed = plane_id.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        };
        let tool_opt = {
            let trimmed = tool_name.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        };
        let subagent_opt = subagent_session_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let Ok(mut branch_guard) = self.branches.lock() else {
            let fallback = session_selector
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("latest"))
                .filter(|s| is_valid_attach_session_id(s))
                .map(ToOwned::to_owned)
                .unwrap_or_else(random_uuid_v4);
            return (fallback, 0);
        };
        let (session_id, maybe_new) =
            resolve_external_branch_candidate(&branch_guard, session_selector, summary);
        let write_res = StateDb::open(&self.dir).and_then(|db| {
            db.with_tx_io(|tx| {
                if let Some(ref branch) = maybe_new {
                    insert_branch_tx(tx, branch)?;
                }
                append_session_event_tx(
                    tx,
                    &session_id,
                    SessionEventKind::PlaneToolExecution,
                    plane_opt,
                    tool_opt,
                    Some(is_error),
                    subagent_opt,
                    summary.to_string(),
                    payload,
                )
            })
        });
        match write_res {
            Ok(seq) => {
                if let Some(branch) = maybe_new {
                    branch_guard.push(StoredBranch {
                        record: branch,
                        parent_session_id: None,
                    });
                }
                (session_id, seq)
            }
            Err(_) => (session_id, 0),
        }
    }

    pub fn latest_session_seq(&self, session_id: &str) -> u64 {
        let sid = session_id.trim();
        if sid.is_empty() || !state_db_path(&self.dir).is_file() {
            return 0;
        }
        let Ok(db) = StateDb::open(&self.dir) else {
            return 0;
        };
        db.with_conn(|conn| {
            let wm: Option<i64> = conn
                .query_row(
                    "SELECT high_watermark_seq FROM session_watermarks WHERE session_id = ?1",
                    params![sid],
                    |row| row.get(0),
                )
                .optional()?;
            let max_ev: Option<i64> = conn
                .query_row(
                    "SELECT MAX(seq) FROM session_events WHERE session_id = ?1",
                    params![sid],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            Ok(wm.map_or(0, i64_to_u64).max(max_ev.map_or(0, i64_to_u64)))
        })
        .unwrap_or(0)
    }

    fn lookup_branch_for_events(
        &self,
        selector: &str,
    ) -> Result<BranchLookup, SessionSelectorError> {
        let sel = selector.trim();
        if !is_valid_attach_session_id(sel) {
            return Err(SessionSelectorError::InvalidSelector(selector.to_string()));
        }
        let guard = self
            .branches
            .lock()
            .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?;
        if sel.eq_ignore_ascii_case("latest") {
            return Ok(BranchLookup::Fallback(
                latest_branch_locked(&guard)
                    .map(|b| b.session_id)
                    .ok_or_else(|| SessionSelectorError::NotFound("latest".to_string())),
            ));
        }
        if let Some(found) = guard
            .iter()
            .map(|b| &b.record)
            .filter(|b| b.session_id == sel)
            .max_by(|a, b| a.at.cmp(&b.at).then_with(|| a.items.cmp(&b.items)))
        {
            return Ok(BranchLookup::Exact(found.session_id.clone()));
        }
        Ok(BranchLookup::Fallback(
            resolve_session_selector_locked(&guard, selector).map(|b| b.session_id),
        ))
    }

    fn load_session_event_bounds_tx(
        tx: &Transaction<'_>,
        session_id: &str,
    ) -> rusqlite::Result<(u64, u64)> {
        let wm: Option<i64> = tx
            .query_row(
                "SELECT high_watermark_seq FROM session_watermarks WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?;
        let (min_seq, max_seq): (Option<i64>, Option<i64>) = tx.query_row(
            "SELECT MIN(seq), MAX(seq) FROM session_events WHERE session_id = ?1",
            params![session_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let earliest_seq = min_seq.map_or(0, i64_to_u64);
        let latest_seq = wm.map_or(0, i64_to_u64).max(max_seq.map_or(0, i64_to_u64));
        Ok((earliest_seq, latest_seq))
    }

    pub fn sync_session_events(
        &self,
        selector: &str,
        since_seq: u64,
        limit: usize,
    ) -> Result<SessionSyncBatch, SessionSelectorError> {
        let sel = selector.trim();
        let lookup = self.lookup_branch_for_events(selector)?;
        let cap = limit.clamp(1, MAX_SYNC_BATCH_LIMIT);
        if !state_db_path(&self.dir).is_file() {
            let session_id = match lookup {
                BranchLookup::Exact(sid) => sid,
                BranchLookup::Fallback(fallback) => fallback?,
            };
            return Ok(SessionSyncBatch {
                session_id,
                since_seq,
                latest_seq: 0,
                earliest_seq: 0,
                next_since_seq: 0,
                has_more: false,
                truncated: false,
                events: Vec::new(),
            });
        }
        let db = StateDb::open(&self.dir)
            .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?;
        let fetch_limit = u64_to_i64((cap as u64).saturating_add(1));
        let since_i64 = u64_to_i64(since_seq);
        db.with_conn(|conn| {
            let tx = conn.transaction()?;
            let session_id = match resolve_event_session_id_conn(&tx, sel, lookup)? {
                Ok(sid) => sid,
                Err(err) => return Ok(Err(err)),
            };
            let (earliest_seq, latest_seq) = Self::load_session_event_bounds_tx(&tx, &session_id)?;
            let mut stmt = tx.prepare(
                "SELECT event_json FROM session_events
                 WHERE session_id = ?1 AND seq > ?2
                 ORDER BY seq ASC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![&session_id, since_i64, fetch_limit], |row| {
                row.get::<_, String>(0)
            })?;
            let mut events = Vec::new();
            for raw in rows {
                let raw = raw?;
                if let Ok(event) = serde_json::from_str::<SessionEvent>(&raw) {
                    events.push(event);
                }
            }
            drop(stmt);
            let truncated = if earliest_seq > 0 {
                earliest_seq > 1 && since_seq.saturating_add(1) < earliest_seq
            } else {
                since_seq < latest_seq
            };
            let has_more = events.len() > cap;
            events.truncate(cap);
            let next_since_seq = events
                .last()
                .map_or_else(|| since_seq.min(latest_seq), |e| e.seq);
            Ok(Ok(SessionSyncBatch {
                session_id,
                since_seq,
                latest_seq,
                earliest_seq,
                next_since_seq,
                has_more,
                truncated,
                events,
            }))
        })
        .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?
    }

    pub fn sync_session_events_tail(
        &self,
        selector: &str,
        limit: usize,
    ) -> Result<SessionSyncBatch, SessionSelectorError> {
        let sel = selector.trim();
        let lookup = self.lookup_branch_for_events(selector)?;
        let cap = limit.clamp(1, MAX_SYNC_BATCH_LIMIT);
        if !state_db_path(&self.dir).is_file() {
            let session_id = match lookup {
                BranchLookup::Exact(sid) => sid,
                BranchLookup::Fallback(fallback) => fallback?,
            };
            return Ok(SessionSyncBatch {
                session_id,
                since_seq: 0,
                latest_seq: 0,
                earliest_seq: 0,
                next_since_seq: 0,
                has_more: false,
                truncated: false,
                events: Vec::new(),
            });
        }
        let db = StateDb::open(&self.dir)
            .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?;
        let fetch_limit = u64_to_i64((cap as u64).saturating_add(1));
        db.with_conn(|conn| {
            let tx = conn.transaction()?;
            let session_id = match resolve_event_session_id_conn(&tx, sel, lookup)? {
                Ok(sid) => sid,
                Err(err) => return Ok(Err(err)),
            };
            let (earliest_seq, latest_seq) = Self::load_session_event_bounds_tx(&tx, &session_id)?;
            let mut stmt = tx.prepare(
                "SELECT event_json FROM session_events
                 WHERE session_id = ?1
                 ORDER BY seq DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![&session_id, fetch_limit], |row| {
                row.get::<_, String>(0)
            })?;
            let mut events = Vec::new();
            for raw in rows {
                let raw = raw?;
                if let Ok(event) = serde_json::from_str::<SessionEvent>(&raw) {
                    events.push(event);
                }
            }
            drop(stmt);
            let tail_truncated = events.len() > cap;
            events.truncate(cap);
            events.reverse();
            let since_seq = if tail_truncated {
                events.first().map_or(0, |e| e.seq.saturating_sub(1))
            } else {
                0
            };
            let truncated = tail_truncated
                || if earliest_seq > 0 {
                    earliest_seq > 1 && since_seq.saturating_add(1) < earliest_seq
                } else {
                    since_seq < latest_seq
                };
            Ok(Ok(SessionSyncBatch {
                session_id,
                since_seq,
                latest_seq,
                earliest_seq,
                next_since_seq: latest_seq,
                has_more: false,
                truncated,
                events,
            }))
        })
        .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?
    }

    pub fn bind_client_scope_to_session(
        &self,
        client_scope: &str,
        target_selector: &str,
    ) -> Result<String, SessionSelectorError> {
        let sel = target_selector.trim();
        let lookup = self.lookup_branch_for_events(target_selector)?;
        let target_sid = match lookup {
            BranchLookup::Exact(sid) => sid,
            BranchLookup::Fallback(fallback) => {
                if !sel.eq_ignore_ascii_case("latest") && state_db_path(&self.dir).is_file() {
                    let has_events = StateDb::open(&self.dir)
                        .and_then(|db| db.with_conn(|conn| session_has_event_state_conn(conn, sel)))
                        .unwrap_or(false);
                    if has_events {
                        sel.to_string()
                    } else {
                        fallback?
                    }
                } else {
                    fallback?
                }
            }
        };
        let scope = client_scope.trim();
        if !scope.is_empty() {
            let mut guard = self
                .scope_grafts
                .lock()
                .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?;
            if guard.get(scope).map(String::as_str) != Some(target_sid.as_str()) {
                let ts = now_ms();
                let write_res = StateDb::open(&self.dir).and_then(|db| {
                    db.with_tx_io(|tx| {
                        tx.execute(
                            "INSERT INTO session_scope_grafts (client_scope, session_id, updated_at)
                             VALUES (?1, ?2, ?3)
                             ON CONFLICT(client_scope) DO UPDATE SET
                                 session_id = excluded.session_id,
                                 updated_at = excluded.updated_at",
                            params![scope, &target_sid, ts],
                        )
                        .map_err(sqlite_io)?;
                        Ok(())
                    })
                });
                write_res.map_err(|err| {
                    SessionSelectorError::NotFound(format!(
                        "{target_sid}: failed to persist scope graft: {err}"
                    ))
                })?;
                guard.insert(scope.to_string(), target_sid.clone());
            }
        }
        Ok(target_sid)
    }

    pub fn migrate_session_events(&self, old: &str, new: &str) -> io::Result<()> {
        let old_sid = old.trim();
        let new_sid = new.trim();
        if old_sid.is_empty() || new_sid.is_empty() || old_sid == new_sid {
            return Ok(());
        }
        if !state_db_path(&self.dir).is_file() {
            return Ok(());
        }
        let mut guard = self
            .scope_grafts
            .lock()
            .map_err(|_| io::Error::other("session scope grafts lock poisoned"))?;
        let db = StateDb::open(&self.dir)?;
        let grafts_moved = db.with_tx_io(|tx| {
            let old_wm = load_watermark_tx(tx, old_sid)?;
            let old_events = load_session_events_tx(tx, old_sid)?;
            let new_wm = load_watermark_tx(tx, new_sid)?;
            let new_events = load_session_events_tx(tx, new_sid)?;
            let ts = now_ms();
            let updated_grafts = tx
                .execute(
                    "UPDATE session_scope_grafts SET session_id = ?1, updated_at = ?2
                     WHERE session_id = ?3",
                    params![new_sid, ts, old_sid],
                )
                .map_err(sqlite_io)?;
            let has_old_stream = old_wm.is_some() || !old_events.is_empty();
            if !has_old_stream && updated_grafts == 0 {
                return Ok(false);
            }
            if has_old_stream {
                tx.execute(
                    "DELETE FROM session_events WHERE session_id = ?1",
                    params![old_sid],
                )
                .map_err(sqlite_io)?;
                tx.execute(
                    "DELETE FROM session_watermarks WHERE session_id = ?1",
                    params![old_sid],
                )
                .map_err(sqlite_io)?;

                let old_max = old_events.iter().map(|e| e.seq).max().unwrap_or(0);
                let old_latest = old_wm.unwrap_or(0).max(old_max);
                if new_events.is_empty() && new_wm.is_none() {
                    for ev in &old_events {
                        insert_session_event_row_tx(tx, new_sid, ev)?;
                    }
                    if old_latest > 0 {
                        upsert_watermark_tx(tx, new_sid, old_latest)?;
                    }
                } else {
                    tx.execute(
                        "DELETE FROM session_events WHERE session_id = ?1",
                        params![new_sid],
                    )
                    .map_err(sqlite_io)?;
                    tx.execute(
                        "DELETE FROM session_watermarks WHERE session_id = ?1",
                        params![new_sid],
                    )
                    .map_err(sqlite_io)?;
                    for ev in &old_events {
                        insert_session_event_row_tx(tx, new_sid, ev)?;
                    }
                    let mut cursor = old_latest.saturating_add(1).max(1);
                    for mut ev in new_events {
                        ev.seq = cursor;
                        cursor = cursor.saturating_add(1);
                        insert_session_event_row_tx(tx, new_sid, &ev)?;
                    }
                    let merged_wm = cursor
                        .saturating_sub(1)
                        .max(old_latest)
                        .max(new_wm.unwrap_or(0));
                    if merged_wm > 0 {
                        upsert_watermark_tx(tx, new_sid, merged_wm)?;
                    }
                }
            }
            Ok(updated_grafts > 0)
        })?;
        if grafts_moved {
            for target in guard.values_mut() {
                if target == old_sid {
                    *target = new_sid.to_string();
                }
            }
        }
        Ok(())
    }

    pub fn grafted_session_for_scope(&self, client_scope: &str) -> Option<BranchRecord> {
        let scope = client_scope.trim();
        if scope.is_empty() {
            return None;
        }
        let target_sid = {
            let guard = self.scope_grafts.lock().ok()?;
            guard.get(scope).cloned()?
        };
        let branches = self.branches.lock().ok()?;
        branches
            .iter()
            .map(|b| &b.record)
            .filter(|b| b.session_id == target_sid)
            .max_by(|a, b| a.at.cmp(&b.at).then_with(|| a.items.cmp(&b.items)))
            .cloned()
    }

    pub fn clear_client_scope_graft(&self, client_scope: &str) {
        let scope = client_scope.trim();
        if scope.is_empty() {
            return;
        }
        let Ok(mut guard) = self.scope_grafts.lock() else {
            return;
        };
        if !guard.contains_key(scope) {
            return;
        }
        let write_res = StateDb::open(&self.dir).and_then(|db| {
            db.with_tx_io(|tx| {
                tx.execute(
                    "DELETE FROM session_scope_grafts WHERE client_scope = ?1",
                    params![scope],
                )
                .map_err(sqlite_io)?;
                Ok(())
            })
        });
        if write_res.is_ok() {
            guard.remove(scope);
        }
    }

    pub fn issue_graft_token(&self, session_id: &str) -> String {
        self.issue_graft_token_at(session_id, now_ms())
    }

    fn issue_graft_token_at(&self, session_id: &str, now: i64) -> String {
        let sid = session_id.trim();
        if sid.is_empty() {
            return String::new();
        }
        let Ok(mut map) = self.pending_graft_tokens.lock() else {
            return String::new();
        };
        prune_expired_graft_tokens(&mut map, now);
        while map.len() >= GRAFT_TOKEN_MAX_PENDING {
            let Some(oldest_key) = map
                .iter()
                .min_by_key(|(_, entry)| (entry.issued_at_ms, entry.seq))
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            map.remove(&oldest_key);
        }
        let token = generate_graft_token();
        let seq = GRAFT_TOKEN_SEQ.fetch_add(1, Ordering::Relaxed);
        map.insert(
            token.clone(),
            PendingGraftToken {
                session_id: sid.to_string(),
                issued_at_ms: now,
                seq,
            },
        );
        token
    }

    pub fn consume_graft_token(&self, token: &str) -> Option<String> {
        self.consume_graft_token_at(token, now_ms())
    }

    fn consume_graft_token_at(&self, token: &str, now: i64) -> Option<String> {
        let tok = token.trim();
        if tok.is_empty() || !tok.starts_with(GRAFT_TOKEN_PREFIX) {
            return None;
        }
        let Ok(mut map) = self.pending_graft_tokens.lock() else {
            return None;
        };
        prune_expired_graft_tokens(&mut map, now);
        map.remove(tok).map(|entry| entry.session_id)
    }

    pub fn set_session_workspace(&self, session_id: &str, workspace: &str) {
        let sid = session_id.trim();
        let ws = workspace.trim();
        if sid.is_empty() || ws.is_empty() {
            return;
        }
        let Ok(mut ws_guard) = self.workspaces.lock() else {
            return;
        };
        if ws_guard.get(sid).map(String::as_str) == Some(ws) {
            return;
        }
        let write_res = StateDb::open(&self.dir)
            .and_then(|db| db.with_tx_io(|tx| upsert_session_workspace_tx(tx, sid, ws)));
        if write_res.is_ok() {
            ws_guard.insert(sid.to_string(), ws.to_string());
        }
    }

    pub fn session_workspace(&self, session_id: &str) -> Option<String> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return None;
        }
        let guard = self.workspaces.lock().ok()?;
        guard.get(sid).cloned()
    }

    pub fn all_session_workspaces(&self) -> BTreeMap<String, String> {
        self.workspaces
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn record_transcript(&self, session_id: &str, messages: &[Value]) {
        let sid = session_id.trim();
        if sid.is_empty() || messages.is_empty() {
            return;
        }
        let Ok(messages_json) = serde_json::to_string(messages) else {
            return;
        };
        let Ok(mut guard) = self.transcripts.lock() else {
            return;
        };
        let ts = now_ms();
        let write_res = StateDb::open(&self.dir).and_then(|db| {
            db.with_tx_io(|tx| upsert_session_transcript_tx(tx, sid, &messages_json, ts))
        });
        if write_res.is_ok() {
            guard.insert(sid.to_string(), messages.to_vec());
        }
    }

    pub fn append_transcript_messages(&self, session_id: &str, delta_messages: &[Value]) {
        let sid = session_id.trim();
        if sid.is_empty() || delta_messages.is_empty() {
            return;
        }
        let Ok(mut guard) = self.transcripts.lock() else {
            return;
        };
        let mut next = guard.get(sid).cloned().unwrap_or_default();
        next.extend(delta_messages.iter().cloned());
        let Ok(messages_json) = serde_json::to_string(&next) else {
            return;
        };
        let ts = now_ms();
        let write_res = StateDb::open(&self.dir).and_then(|db| {
            db.with_tx_io(|tx| upsert_session_transcript_tx(tx, sid, &messages_json, ts))
        });
        if write_res.is_ok() {
            guard.insert(sid.to_string(), next);
        }
    }

    pub fn session_transcript(&self, session_id: &str) -> Vec<Value> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Vec::new();
        }
        let Ok(guard) = self.transcripts.lock() else {
            return Vec::new();
        };
        guard.get(sid).cloned().unwrap_or_default()
    }

    pub fn clear_transcript(&self, session_id: &str) -> bool {
        let sid = session_id.trim();
        if sid.is_empty() {
            return false;
        }
        let Ok(mut guard) = self.transcripts.lock() else {
            return false;
        };
        if !guard.contains_key(sid) {
            return false;
        }
        if state_db_path(&self.dir).is_file() {
            let write_res = StateDb::open(&self.dir).and_then(|db| {
                db.with_tx_io(|tx| {
                    tx.execute(
                        "DELETE FROM session_transcripts WHERE session_id = ?1",
                        params![sid],
                    )
                    .map_err(sqlite_io)?;
                    Ok(())
                })
            });
            if write_res.is_err() {
                return false;
            }
        }
        guard.remove(sid);
        true
    }

    pub fn session_spill_blocks(&self, session_id: &str) -> Vec<SpillBlockMeta> {
        let transcript = self.session_transcript(session_id);
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        for msg in &transcript {
            collect_spill_refs(msg, &mut seen, &mut ids);
        }
        let spill_dir = self.dir.join("spill");
        let mut blocks = Vec::new();
        for id in ids {
            let path = spill_dir.join(format!("{id}.txt"));
            let Ok(meta) = fs::metadata(&path) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            blocks.push(SpillBlockMeta {
                id,
                bytes: meta.len() as usize,
            });
        }
        blocks
    }

    pub fn read_spill_block_page(
        &self,
        block_id: &str,
        offset: usize,
        limit: usize,
    ) -> Option<SpillBlockPage> {
        if !is_valid_spill_block_id(block_id) {
            return None;
        }
        let path = self.dir.join("spill").join(format!("{block_id}.txt"));
        let meta = fs::metadata(&path).ok()?;
        if !meta.is_file() {
            return None;
        }
        let buf = fs::read(&path).ok()?;
        let total = buf.len();
        let mut start = offset.min(total);
        let mut align_fwd = 0usize;
        while start < total && align_fwd < 3 && (buf[start] & 0xc0) == 0x80 {
            start += 1;
            align_fwd += 1;
        }
        let end = crate::context_store::utf8_safe_end(&buf, start, start.saturating_add(limit));
        let truncated = end < total;
        let next_offset = truncated.then_some(end);
        let content = String::from_utf8_lossy(&buf[start..end]).into_owned();
        Some(SpillBlockPage {
            id: block_id.to_string(),
            offset: start,
            next_offset,
            total_bytes: total,
            truncated,
            content,
        })
    }

    fn put_inner(&self, branch: BranchRecord, parent_session_id: Option<&str>) {
        let Ok(mut guard) = self.branches.lock() else {
            return;
        };
        let (sid, session_rows, updated_existing) =
            prepare_branch_upsert(&guard, branch, parent_session_id);
        let write_res = StateDb::open(&self.dir)
            .and_then(|db| db.with_tx_io(|tx| upsert_session_branches_tx(tx, &sid, &session_rows)));
        if write_res.is_ok() {
            apply_branch_upsert(&mut guard, &sid, session_rows, updated_existing);
        }
    }

    pub fn put(&self, branch: BranchRecord) {
        self.put_inner(branch, None);
    }

    /// Persist a subagent branch record with its real timestamp and store its parent
    /// identity inside `session_branches.record_json` so `latest` excludes it even
    /// after parent deletion or cold restart.
    pub fn put_subagent(&self, branch: BranchRecord, parent_session_id: &str) {
        self.put_inner(branch, Some(parent_session_id));
    }

    pub fn clear_kept(&self, session_id: &str) {
        let Ok(mut guard) = self.branches.lock() else {
            return;
        };
        if !guard.iter().any(|b| b.record.session_id == session_id) {
            return;
        }
        let mut session_rows: Vec<StoredBranch> = guard
            .iter()
            .filter(|b| b.record.session_id == session_id)
            .cloned()
            .collect();
        let Some(first) = session_rows.first_mut() else {
            return;
        };
        first.record.kept = None;
        let write_res = StateDb::open(&self.dir).and_then(|db| {
            db.with_tx_io(|tx| upsert_session_branches_tx(tx, session_id, &session_rows))
        });
        if write_res.is_ok()
            && let Some(slot) = guard.iter_mut().find(|b| b.record.session_id == session_id)
        {
            slot.record.kept = None;
        }
    }

    pub fn commit_session_turn(
        &self,
        session_id: &str,
        commit: SessionTurnCommit,
    ) -> io::Result<Option<u64>> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session_id must not be empty",
            ));
        }
        if let Some(ref branch) = commit.branch
            && branch.session_id != sid
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "branch session_id '{}' does not match commit session_id '{sid}'",
                    branch.session_id
                ),
            ));
        }
        let transcript_payload = match commit.transcript {
            Some(msgs) if !msgs.is_empty() => {
                let encoded = serde_json::to_string(&msgs).map_err(json_io)?;
                Some((msgs, encoded))
            }
            _ => None,
        };
        let workspace_target = commit
            .workspace
            .as_deref()
            .map(str::trim)
            .filter(|ws| !ws.is_empty())
            .map(ToOwned::to_owned);

        if commit.branch.is_none()
            && transcript_payload.is_none()
            && workspace_target.is_none()
            && commit.event.is_none()
        {
            return Ok(None);
        }

        // Lock order matches drop_session: branches -> workspaces -> transcripts.
        let mut branch_guard = if commit.branch.is_some() {
            Some(
                self.branches
                    .lock()
                    .map_err(|_| io::Error::other("branches lock poisoned"))?,
            )
        } else {
            None
        };
        let mut ws_guard = if workspace_target.is_some() {
            Some(
                self.workspaces
                    .lock()
                    .map_err(|_| io::Error::other("workspaces lock poisoned"))?,
            )
        } else {
            None
        };
        let mut tr_guard = if transcript_payload.is_some() {
            Some(
                self.transcripts
                    .lock()
                    .map_err(|_| io::Error::other("transcripts lock poisoned"))?,
            )
        } else {
            None
        };

        let prepared_branch = match (commit.branch, branch_guard.as_deref()) {
            (Some(branch), Some(guard)) => Some(prepare_branch_upsert(
                guard,
                branch,
                commit.parent_session_id.as_deref(),
            )),
            _ => None,
        };
        let ws_to_write = workspace_target.filter(|ws| {
            ws_guard
                .as_deref()
                .and_then(|g| g.get(sid))
                .map(String::as_str)
                != Some(ws.as_str())
        });
        if prepared_branch.is_none()
            && transcript_payload.is_none()
            && ws_to_write.is_none()
            && commit.event.is_none()
        {
            return Ok(None);
        }

        let ts = now_ms();
        let db = StateDb::open(&self.dir)?;
        let event_seq = db.with_tx_io(|tx| {
            if let Some((_, ref messages_json)) = transcript_payload {
                upsert_session_transcript_tx(tx, sid, messages_json, ts)?;
            }
            if let Some(ref ws) = ws_to_write {
                upsert_session_workspace_tx(tx, sid, ws)?;
            }
            if let Some((ref branch_sid, ref session_rows, _)) = prepared_branch {
                upsert_session_branches_tx(tx, branch_sid, session_rows)?;
            }
            if let Some(ev) = commit.event {
                let seq = append_session_event_tx(
                    tx,
                    sid,
                    ev.kind,
                    ev.plane_id,
                    ev.tool_name,
                    ev.is_error,
                    ev.subagent_session_id,
                    ev.summary,
                    ev.payload,
                )?;
                Ok(Some(seq))
            } else {
                Ok(None)
            }
        })?;

        if let (Some(guard), Some((branch_sid, session_rows, updated_existing))) =
            (branch_guard.as_mut(), prepared_branch)
        {
            apply_branch_upsert(guard, &branch_sid, session_rows, updated_existing);
        }
        if let (Some(guard), Some(ws)) = (ws_guard.as_mut(), ws_to_write) {
            guard.insert(sid.to_string(), ws);
        }
        if let (Some(guard), Some((msgs, _))) = (tr_guard.as_mut(), transcript_payload) {
            guard.insert(sid.to_string(), msgs);
        }

        Ok(event_seq)
    }

    pub fn drop_session(&self, session_id: &str) -> Option<BranchRecord> {
        let sid = session_id.trim();
        let Ok(mut branch_guard) = self.branches.lock() else {
            return None;
        };
        let Ok(mut ws_guard) = self.workspaces.lock() else {
            return None;
        };
        let Ok(mut tr_guard) = self.transcripts.lock() else {
            return None;
        };
        let Ok(mut graft_guard) = self.scope_grafts.lock() else {
            return None;
        };
        let Ok(mut plane_guard) = self.plane_bindings.lock() else {
            return None;
        };
        let gone = branch_guard
            .iter()
            .find(|b| b.record.session_id == session_id)
            .map(|b| b.record.clone());
        let has_ws =
            ws_guard.contains_key(session_id) || (sid != session_id && ws_guard.contains_key(sid));
        let has_tr = !sid.is_empty() && tr_guard.contains_key(sid);
        let has_graft = graft_guard
            .values()
            .any(|target| target == session_id || target == sid);
        let has_plane = plane_guard
            .iter()
            .any(|b| b.session_id == session_id || (!sid.is_empty() && b.session_id == sid));

        if state_db_path(&self.dir).is_file() {
            let write_res = StateDb::open(&self.dir).and_then(|db| {
                db.with_tx_io(|tx| {
                    if !sid.is_empty() {
                        tx.execute(
                            "DELETE FROM session_transcripts WHERE session_id = ?1",
                            params![sid],
                        )
                        .map_err(sqlite_io)?;
                    }
                    tx.execute(
                        "DELETE FROM session_events WHERE session_id = ?1 OR session_id = ?2",
                        params![session_id, sid],
                    )
                    .map_err(sqlite_io)?;
                    tx.execute(
                        "DELETE FROM session_watermarks WHERE session_id = ?1 OR session_id = ?2",
                        params![session_id, sid],
                    )
                    .map_err(sqlite_io)?;
                    tx.execute(
                        "DELETE FROM session_scope_grafts WHERE session_id = ?1 OR session_id = ?2",
                        params![session_id, sid],
                    )
                    .map_err(sqlite_io)?;
                    if !sid.is_empty() {
                        tx.execute(
                            "DELETE FROM session_plane_bindings WHERE session_id = ?1 OR session_id = ?2",
                            params![session_id, sid],
                        )
                        .map_err(sqlite_io)?;
                    } else {
                        tx.execute(
                            "DELETE FROM session_plane_bindings WHERE session_id = ?1",
                            params![session_id],
                        )
                        .map_err(sqlite_io)?;
                    }
                    if gone.is_some() {
                        delete_session_branches_tx(tx, session_id)?;
                    }
                    if has_ws {
                        tx.execute(
                            "DELETE FROM session_workspaces WHERE workspace_key = ?1 OR workspace_key = ?2",
                            params![session_id, sid],
                        )
                        .map_err(sqlite_io)?;
                    }
                    Ok(())
                })
            });
            if write_res.is_err() {
                return None;
            }
        } else if gone.is_none() && !has_ws && !has_tr && !has_graft && !has_plane {
            return None;
        }

        if has_tr {
            tr_guard.remove(sid);
        }
        if has_graft {
            graft_guard.retain(|_, target| target != session_id && target != sid);
        }
        if has_plane {
            plane_guard
                .retain(|b| b.session_id != session_id && (sid.is_empty() || b.session_id != sid));
        }
        if has_ws {
            ws_guard.remove(session_id);
            if sid != session_id {
                ws_guard.remove(sid);
            }
        }
        if gone.is_some() {
            branch_guard.retain(|b| b.record.session_id != session_id);
        }
        gone
    }

    pub fn archive(&self, session_id: &str) -> Option<BranchRecord> {
        let mut gone = self.drop_session(session_id)?;
        gone.archived_at = Some(now_ms());
        let mut archived = read_archive(&self.dir);
        archived.push(gone.clone());
        write_archive(&self.dir, &archived);
        Some(gone)
    }

    pub fn all(&self) -> Vec<BranchRecord> {
        self.branches
            .lock()
            .map(|g| g.iter().map(|b| b.record.clone()).collect())
            .unwrap_or_default()
    }

    pub fn size(&self) -> usize {
        self.branches.lock().map(|g| g.len()).unwrap_or(0)
    }

    pub fn plane_binding(&self, session_id: &str) -> Option<PlaneBindingRecord> {
        let guard = self.plane_bindings.lock().ok()?;
        guard.iter().find(|b| b.session_id == session_id).cloned()
    }

    pub fn session_id_for_client(&self, client_session_fp: &str) -> Option<String> {
        let fp = client_session_fp.trim();
        if fp.is_empty() {
            return None;
        }
        let guard = self.branches.lock().ok()?;
        guard
            .iter()
            .map(|b| &b.record)
            .filter(|b| b.client_session_fp.as_deref() == Some(fp))
            .max_by(|a, b| {
                a.at.cmp(&b.at)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            })
            .map(|b| b.session_id.clone())
    }

    pub fn plane_binding_for_client(&self, client_session_fp: &str) -> Option<PlaneBindingRecord> {
        let fp = client_session_fp.trim();
        if fp.is_empty() {
            return None;
        }
        if let Some(session_id) = self.session_id_for_client(fp) {
            return self.plane_binding(&session_id);
        }
        let guard = self.plane_bindings.lock().ok()?;
        guard
            .iter()
            .filter(|b| b.client_session_fp.as_deref() == Some(fp))
            .max_by(|a, b| {
                a.at.cmp(&b.at)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            })
            .cloned()
    }

    pub fn set_plane_binding(
        &self,
        session_id: &str,
        client_session_fp: Option<&str>,
        planes: &[ExecutionPlaneSpec],
    ) -> io::Result<PlaneBindingRecord> {
        let explicit_fp = client_session_fp
            .map(str::trim)
            .filter(|fp| !fp.is_empty())
            .map(ToOwned::to_owned);
        let branch_fp = if explicit_fp.is_some() {
            None
        } else {
            self.latest_client_fp_for_session(session_id)
        };
        let mut guard = self
            .plane_bindings
            .lock()
            .map_err(|_| io::Error::other("branch plane bindings lock poisoned"))?;
        let existing_fp = guard
            .iter()
            .find(|b| b.session_id == session_id)
            .and_then(|b| b.client_session_fp.clone())
            .filter(|fp| !fp.is_empty());
        let record = PlaneBindingRecord {
            session_id: session_id.to_string(),
            client_session_fp: explicit_fp.or(existing_fp).or(branch_fp),
            execution_planes: planes.to_vec(),
            planes_fp: planes_fingerprint(planes),
            at: now_ms(),
        };
        let db = StateDb::open(&self.dir)?;
        db.with_tx_io(|tx| upsert_session_plane_binding_tx(tx, &record))?;
        guard.retain(|b| b.session_id != record.session_id);
        guard.push(record.clone());
        Ok(record)
    }

    pub fn clear_plane_binding(&self, session_id: &str) -> io::Result<bool> {
        let mut guard = self
            .plane_bindings
            .lock()
            .map_err(|_| io::Error::other("branch plane bindings lock poisoned"))?;
        if !guard.iter().any(|b| b.session_id == session_id) {
            return Ok(false);
        }
        let mut next = guard.clone();
        next.retain(|b| b.session_id != session_id);
        let db = StateDb::open(&self.dir)?;
        db.with_tx_io(|tx| {
            tx.execute(
                "DELETE FROM session_plane_bindings WHERE session_id = ?1",
                params![session_id],
            )
            .map_err(sqlite_io)?;
            Ok(())
        })?;
        *guard = next;
        Ok(true)
    }

    fn latest_client_fp_for_session(&self, session_id: &str) -> Option<String> {
        let guard = self.branches.lock().ok()?;
        guard
            .iter()
            .map(|b| &b.record)
            .filter(|b| b.session_id == session_id)
            .filter_map(|b| {
                b.client_session_fp
                    .as_deref()
                    .filter(|fp| !fp.is_empty())
                    .map(|fp| (b.at, fp.to_string()))
            })
            .max_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)))
            .map(|(_, fp)| fp)
    }

    #[cfg(test)]
    fn clear_session_events_and_grafts(&self, session_id: &str) {
        let sid = session_id.trim();
        if !state_db_path(&self.dir).is_file() {
            return;
        }
        let Ok(mut guard) = self.scope_grafts.lock() else {
            return;
        };
        let write_res = StateDb::open(&self.dir).and_then(|db| {
            db.with_tx_io(|tx| {
                tx.execute(
                    "DELETE FROM session_events WHERE session_id = ?1 OR session_id = ?2",
                    params![session_id, sid],
                )
                .map_err(sqlite_io)?;
                tx.execute(
                    "DELETE FROM session_watermarks WHERE session_id = ?1 OR session_id = ?2",
                    params![session_id, sid],
                )
                .map_err(sqlite_io)?;
                tx.execute(
                    "DELETE FROM session_scope_grafts WHERE session_id = ?1 OR session_id = ?2",
                    params![session_id, sid],
                )
                .map_err(sqlite_io)?;
                Ok(())
            })
        });
        if write_res.is_ok() {
            guard.retain(|_, target| target != session_id && target != sid);
        }
    }
}

#[cfg(test)]
mod wo_01_3_tests {
    use super::*;
    use tempfile::tempdir;

    fn branch(session_id: &str, items: usize, at: i64) -> BranchRecord {
        BranchRecord {
            session_id: session_id.to_string(),
            items,
            turn_items: Some(items),
            v: Some(2),
            chain: format!("chain-{session_id}-{items}"),
            reply: format!("reply-{session_id}"),
            usage: None,
            model: "test-model".to_string(),
            backend: Some("test-backend".to_string()),
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some(format!("opening-{session_id}")),
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    fn assert_no_legacy_files(dir: &std::path::Path) {
        for name in [
            "sessions.json",
            "sessions.archive.gz",
            "session_events.json",
            "session_transcripts.json",
            "session_planes.json",
            "branch_planes.json",
        ] {
            assert!(
                !dir.join(name).exists(),
                "legacy loose file must not exist: {name}"
            );
        }
    }

    fn raw_sessions(dir: &std::path::Path) -> Value {
        assert_no_legacy_files(dir);
        let db = StateDb::open(dir).expect("state.db readable");
        db.with_conn(|conn| {
            let mut stmt = conn
                .prepare("SELECT record_json FROM session_branches ORDER BY ord ASC")
                .expect("prepare branches");
            let branches: Vec<Value> = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .expect("query branches")
                .map(|r| serde_json::from_str(&r.expect("branch row")).expect("branch json"))
                .collect();
            let mut ws_stmt = conn
                .prepare("SELECT workspace_key, session_id FROM session_workspaces")
                .expect("prepare workspaces");
            let mut workspaces = serde_json::Map::new();
            for row in ws_stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .expect("query workspaces")
            {
                let (k, v) = row.expect("workspace row");
                workspaces.insert(k, Value::String(v));
            }
            Ok(serde_json::json!({
                "branches": branches,
                "workspaces": workspaces,
            }))
        })
        .expect("read state.db sessions")
    }

    #[test]
    fn workspace_persists_across_reopen_and_ignores_blank_inputs() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-alpha", 1, 1_000));

        book.set_session_workspace("  ", "/work/ignored");
        book.set_session_workspace("sess-alpha", "   ");
        assert_eq!(book.session_workspace("sess-alpha"), None);
        assert!(book.all_session_workspaces().is_empty());
        assert_eq!(book.session_workspace("   "), None);

        book.set_session_workspace(" sess-alpha ", " /work/alpha ");
        assert_eq!(
            book.session_workspace("sess-alpha").as_deref(),
            Some("/work/alpha")
        );
        assert_eq!(
            book.session_workspace("  sess-alpha  ").as_deref(),
            Some("/work/alpha")
        );
        let map = book.all_session_workspaces();
        assert_eq!(map.len(), 1);
        assert_eq!(
            map.get("sess-alpha").map(String::as_str),
            Some("/work/alpha")
        );

        let json = raw_sessions(tmp.path());
        assert_eq!(
            json["workspaces"]["sess-alpha"].as_str(),
            Some("/work/alpha")
        );
        assert_eq!(json["branches"].as_array().map(Vec::len), Some(1));
        assert_eq!(
            json["workspaces"].as_object().map(serde_json::Map::len),
            Some(1)
        );

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened.session_workspace("sess-alpha").as_deref(),
            Some("/work/alpha")
        );
        let all = reopened.all();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].session_id, "sess-alpha");
    }

    #[test]
    fn workspace_updates_overwrite_and_preserve_branches() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-a", 1, 10));
        book.set_session_workspace("sess-a", "/work/one");
        book.set_session_workspace("sess-b", "/work/two");
        book.set_session_workspace("sess-a", "/work/one-renamed");
        book.set_session_workspace("sess-a", "/work/one-renamed");

        let reopened = BranchBook::new(tmp.path());
        let map = reopened.all_session_workspaces();
        assert_eq!(map.len(), 2);
        assert_eq!(
            map.get("sess-a").map(String::as_str),
            Some("/work/one-renamed")
        );
        assert_eq!(map.get("sess-b").map(String::as_str), Some("/work/two"));
        assert_eq!(reopened.all().len(), 1);
        assert_eq!(reopened.all()[0].session_id, "sess-a");
    }

    #[test]
    fn put_after_workspace_keeps_workspace_persisted() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.set_session_workspace("sess-order", "/work/order");
        book.put(branch("sess-order", 1, 50));

        let json = raw_sessions(tmp.path());
        assert_eq!(
            json["workspaces"]["sess-order"].as_str(),
            Some("/work/order")
        );
        assert_eq!(json["branches"].as_array().map(Vec::len), Some(1));
        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened.session_workspace("sess-order").as_deref(),
            Some("/work/order")
        );
        assert_eq!(reopened.all().len(), 1);
    }

    #[test]
    fn drop_session_and_archive_remove_workspace_entries() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-drop", 1, 10));
        book.put(branch("sess-archive", 1, 20));
        book.put(branch("sess-keep", 1, 30));
        book.set_session_workspace("sess-drop", "/work/drop");
        book.set_session_workspace("sess-archive", "/work/archive");
        book.set_session_workspace("sess-keep", "/work/keep");

        let gone = book.drop_session("sess-drop").expect("dropped branch");
        assert_eq!(gone.session_id, "sess-drop");
        assert_eq!(book.session_workspace("sess-drop"), None);
        assert_eq!(
            book.session_workspace("sess-keep").as_deref(),
            Some("/work/keep")
        );

        let archived = book.archive("sess-archive").expect("archived branch");
        assert!(archived.archived_at.is_some());
        assert_eq!(book.session_workspace("sess-archive"), None);
        assert_eq!(read_archive(tmp.path()).len(), 1);

        let map = book.all_session_workspaces();
        assert_eq!(map.len(), 1);
        assert!(map.contains_key("sess-keep"));

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        let map = reopened.all_session_workspaces();
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("sess-keep").map(String::as_str), Some("/work/keep"));
        assert_eq!(reopened.session_workspace("sess-drop"), None);
        assert_eq!(reopened.session_workspace("sess-archive"), None);
    }

    #[test]
    fn drop_session_cleans_orphan_workspace_entry() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.set_session_workspace("sess-orphan", "/work/orphan");
        assert!(book.drop_session("sess-orphan").is_none());
        assert_eq!(book.session_workspace("sess-orphan"), None);

        let reopened = BranchBook::new(tmp.path());
        assert!(reopened.all_session_workspaces().is_empty());
    }

    #[test]
    fn selector_latest_resolves_newest_and_reports_empty_book() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        assert_eq!(
            book.resolve_session_selector("latest").unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
        assert_eq!(
            book.resolve_session_selector("  LATEST ").unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );

        book.put(branch("sess-old", 5, 1_000));
        book.put(branch("sess-new", 1, 2_000));
        let picked = book
            .resolve_session_selector("latest")
            .expect("latest branch");
        assert_eq!(picked.session_id, "sess-new");
        let picked_mixed = book
            .resolve_session_selector("LaTeSt")
            .expect("case-insensitive latest");
        assert_eq!(picked_mixed.session_id, "sess-new");

        book.put(branch("sess-tie-a", 3, 2_000));
        let picked = book
            .resolve_session_selector("latest")
            .expect("latest ties on at");
        assert_eq!(picked.session_id, "sess-tie-a");

        book.put(branch("sess-tie-b", 3, 2_000));
        let picked = book
            .resolve_session_selector("latest")
            .expect("latest ties on id");
        assert_eq!(picked.session_id, "sess-tie-b");

        book.put(branch("sess-stale", 99, 1));
        let picked = book
            .resolve_session_selector("latest")
            .expect("latest final");
        assert_eq!(picked.session_id, "sess-tie-b");
    }

    #[test]
    fn selector_exact_id_beats_prefix_and_reports_ambiguity() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-abc", 1, 100));
        book.put(branch("sess-abcd", 9, 900));

        let exact = book
            .resolve_session_selector("sess-abc")
            .expect("exact match");
        assert_eq!(exact.session_id, "sess-abc");
        assert_eq!(exact.items, 1);

        let ambiguous = book
            .resolve_session_selector("sess-ab")
            .expect_err("shared prefix must be ambiguous");
        assert_eq!(
            ambiguous,
            SessionSelectorError::AmbiguousPrefix {
                prefix: "sess-ab".to_string(),
                candidates: vec!["sess-abc".to_string(), "sess-abcd".to_string()],
            }
        );
        assert!(ambiguous.to_string().contains("sess-abc"));
        assert!(ambiguous.to_string().contains("sess-abcd"));

        book.put(branch("sess-z", 1, 50));
        let single = book
            .resolve_session_selector("  sess-z ")
            .expect("trimmed exact match");
        assert_eq!(single.session_id, "sess-z");

        let missing = book
            .resolve_session_selector("sess-zz")
            .expect_err("missing prefix");
        assert_eq!(
            missing,
            SessionSelectorError::NotFound("sess-zz".to_string())
        );
    }

    #[test]
    fn selector_unique_short_prefix_resolves_newest_record() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("a1b2c3d4-session", 2, 200));
        book.put(branch("z9y8x7w6-session", 1, 100));

        let short = book
            .resolve_session_selector("a1b2c3")
            .expect("6-char prefix");
        assert_eq!(short.session_id, "a1b2c3d4-session");
        let trimmed = book
            .resolve_session_selector("  a1b2c3d4  ")
            .expect("trimmed prefix");
        assert_eq!(trimmed.session_id, "a1b2c3d4-session");
        let full = book
            .resolve_session_selector("z9y8x7w6-session")
            .expect("full id");
        assert_eq!(full.session_id, "z9y8x7w6-session");

        let dup_dir = tempdir().expect("dup tempdir");
        let dup_db = StateDb::open(dup_dir.path()).expect("open dup state.db");
        dup_db
            .with_tx_io(|tx| {
                for rec in [
                    branch("dup-a-session", 1, 100),
                    branch("dup-a-session", 5, 500),
                    branch("dup-b-session", 2, 300),
                ] {
                    insert_branch_tx(tx, &rec)?;
                }
                tx.execute(
                    "INSERT INTO session_workspaces (workspace_key, session_id) VALUES (?1, ?2)",
                    params!["dup-a-session", "/work/dup"],
                )
                .map_err(sqlite_io)?;
                Ok(())
            })
            .expect("seed duplicate branches");
        assert_no_legacy_files(dup_dir.path());
        let dup_book = BranchBook::new(dup_dir.path());
        let exact_dup = dup_book
            .resolve_session_selector("dup-a-session")
            .expect("duplicate exact record");
        assert_eq!(exact_dup.at, 500);
        assert_eq!(exact_dup.items, 5);
        let prefix_dup = dup_book
            .resolve_session_selector("dup-a-")
            .expect("duplicate prefix record");
        assert_eq!(prefix_dup.at, 500);
        assert_eq!(prefix_dup.items, 5);
        assert_eq!(
            dup_book.session_workspace("dup-a-session").as_deref(),
            Some("/work/dup")
        );
    }

    #[test]
    fn selector_rejects_invalid_and_traversal_inputs() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-valid", 1, 10));
        let too_long = "x".repeat(129);
        let bad_selectors = [
            "",
            "   ",
            "../etc/passwd",
            "a/b",
            "a\\b",
            "sess..1",
            "sess\n1",
            too_long.as_str(),
        ];
        for bad in bad_selectors {
            let err = book
                .resolve_session_selector(bad)
                .expect_err("invalid selector must be rejected");
            assert_eq!(
                err,
                SessionSelectorError::InvalidSelector(bad.to_string()),
                "selector={bad:?}"
            );
            assert!(err.to_string().contains("invalid session selector"));
            assert!(std::error::Error::source(&err).is_none());
        }
        let not_found = book
            .resolve_session_selector("unknown-id")
            .expect_err("unknown selector");
        assert_eq!(
            not_found,
            SessionSelectorError::NotFound("unknown-id".to_string())
        );
        assert!(not_found.to_string().contains("session not found"));
    }

    #[test]
    fn session_spill_blocks_scans_transcript_dedups_and_skips_missing_or_invalid() {
        let tmp = tempdir().expect("tempdir");
        let spill_dir = tmp.path().join("spill");
        fs::create_dir_all(&spill_dir).expect("create spill dir");
        fs::write(spill_dir.join("spill-alpha_01.txt"), "hello spill one").expect("write alpha");
        fs::write(spill_dir.join("spill-beta-02.txt"), "second body").expect("write beta");
        fs::write(spill_dir.join("spill-unreferenced.txt"), "not referenced")
            .expect("write unreferenced");
        fs::create_dir_all(spill_dir.join("spill-dir_03.txt")).expect("create spill dir entry");

        let too_long_id = format!("spill-{}", "a".repeat(251));
        let book = BranchBook::new(tmp.path());
        book.record_transcript(
            "sess-spill",
            &[
                serde_json::json!({
                    "role": "tool",
                    "content": format!(
                        "saved to /tmp/spill/spill-alpha_01.txt and missing spill-missing999 plus {too_long_id} and bare spill- and spill-../secret"
                    ),
                }),
                serde_json::json!({
                    "role": "assistant",
                    "parts": [
                        { "text": "re-check spill-alpha_01 and dir spill-dir_03" },
                        { "meta": { "ref": "also see spill-beta-02" } }
                    ]
                }),
            ],
        );

        let blocks = book.session_spill_blocks("sess-spill");
        assert_eq!(
            blocks,
            vec![
                SpillBlockMeta {
                    id: "spill-alpha_01".to_string(),
                    bytes: "hello spill one".len(),
                },
                SpillBlockMeta {
                    id: "spill-beta-02".to_string(),
                    bytes: "second body".len(),
                },
            ]
        );
        assert!(book.session_spill_blocks("sess-other").is_empty());
        assert!(book.session_spill_blocks("   ").is_empty());

        let meta_json = serde_json::to_value(&blocks[0]).expect("serialize SpillBlockMeta");
        assert_eq!(
            meta_json,
            serde_json::json!({ "id": "spill-alpha_01", "bytes": 15 })
        );
    }

    #[test]
    fn read_spill_block_page_paginates_multibyte_utf8_and_aligns_mid_char_offset() {
        let tmp = tempdir().expect("tempdir");
        let spill_dir = tmp.path().join("spill");
        fs::create_dir_all(&spill_dir).expect("create spill dir");
        let payload = "A你好\u{20000}Z";
        assert_eq!(payload.len(), 12);
        fs::write(spill_dir.join("spill-utf8_01.txt"), payload).expect("write utf8 spill");

        let max_len_id = format!("spill-{}", "k".repeat(250));
        assert_eq!(max_len_id.len(), 256);
        assert!(is_valid_spill_block_id(&max_len_id));

        let book = BranchBook::new(tmp.path());

        let mut assembled = String::new();
        let mut cursor = 0usize;
        let mut pages = Vec::new();
        loop {
            let page = book
                .read_spill_block_page("spill-utf8_01", cursor, 5)
                .expect("utf8 page");
            assembled.push_str(&page.content);
            let next = page.next_offset;
            pages.push(page);
            match next {
                Some(next_off) => cursor = next_off,
                None => break,
            }
        }
        assert_eq!(assembled, payload);
        assert_eq!(
            pages,
            vec![
                SpillBlockPage {
                    id: "spill-utf8_01".to_string(),
                    offset: 0,
                    next_offset: Some(4),
                    total_bytes: 12,
                    truncated: true,
                    content: "A你".to_string(),
                },
                SpillBlockPage {
                    id: "spill-utf8_01".to_string(),
                    offset: 4,
                    next_offset: Some(7),
                    total_bytes: 12,
                    truncated: true,
                    content: "好".to_string(),
                },
                SpillBlockPage {
                    id: "spill-utf8_01".to_string(),
                    offset: 7,
                    next_offset: None,
                    total_bytes: 12,
                    truncated: false,
                    content: "\u{20000}Z".to_string(),
                },
            ]
        );

        let mid_3byte = book
            .read_spill_block_page("spill-utf8_01", 2, 16)
            .expect("mid 3-byte char offset");
        assert_eq!(mid_3byte.offset, 4);
        assert_eq!(mid_3byte.content, "好\u{20000}Z");
        assert_eq!(mid_3byte.next_offset, None);
        assert!(!mid_3byte.truncated);

        let mid_4byte = book
            .read_spill_block_page("spill-utf8_01", 8, 16)
            .expect("mid 4-byte char offset");
        assert_eq!(mid_4byte.offset, 11);
        assert_eq!(mid_4byte.content, "Z");
        assert_eq!(mid_4byte.next_offset, None);
        assert!(!mid_4byte.truncated);

        let past_end = book
            .read_spill_block_page("spill-utf8_01", 999, 16)
            .expect("offset past end");
        assert_eq!(past_end.offset, 12);
        assert_eq!(past_end.next_offset, None);
        assert_eq!(past_end.total_bytes, 12);
        assert!(!past_end.truncated);
        assert_eq!(past_end.content, "");

        let page_json = serde_json::to_value(&pages[0]).expect("serialize SpillBlockPage");
        assert_eq!(
            page_json,
            serde_json::json!({
                "id": "spill-utf8_01",
                "offset": 0,
                "nextOffset": 4,
                "totalBytes": 12,
                "truncated": true,
                "content": "A你",
            })
        );
    }

    #[test]
    fn read_spill_block_page_rejects_traversal_invalid_ids_and_missing_files() {
        let tmp = tempdir().expect("tempdir");
        let spill_dir = tmp.path().join("spill");
        fs::create_dir_all(&spill_dir).expect("create spill dir");
        fs::write(tmp.path().join("secret.txt"), "top-secret").expect("write decoy outside spill");
        fs::write(tmp.path().join("spill-outside.txt"), "outside").expect("write outside spill");
        fs::create_dir_all(spill_dir.join("spill-isdir.txt")).expect("create spill dir decoy");

        let book = BranchBook::new(tmp.path());
        let too_long = format!("spill-{}", "x".repeat(251));
        assert_eq!(too_long.len(), 257);

        let rejected = [
            "",
            "spill-",
            "cb-12345",
            "secret",
            "../secret",
            "spill-../secret",
            "spill-..\\secret",
            "spill-a/b",
            "spill-a\\b",
            "spill-a..b",
            "spill-a\0b",
            " spill-valid ",
            "spill-a.txt",
            too_long.as_str(),
            "spill-nonexistent",
            "spill-isdir",
        ];
        for bad_id in rejected {
            assert_eq!(
                book.read_spill_block_page(bad_id, 0, 64),
                None,
                "block_id={bad_id:?} must be rejected"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn branch(session_id: &str, items: usize, at: i64) -> BranchRecord {
        BranchRecord {
            session_id: session_id.to_string(),
            items,
            turn_items: Some(items),
            v: Some(2),
            chain: format!("chain-{session_id}-{items}"),
            reply: format!("reply-{session_id}"),
            usage: None,
            model: "test-model".to_string(),
            backend: Some("test-backend".to_string()),
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some(format!("opening-{session_id}")),
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    fn assert_no_legacy_files(dir: &Path) {
        for name in [
            "sessions.json",
            "sessions.archive.gz",
            "session_events.json",
            "session_transcripts.json",
            "session_planes.json",
            "branch_planes.json",
        ] {
            assert!(
                !dir.join(name).exists(),
                "legacy loose file must not exist: {name}"
            );
        }
    }

    fn raw_events(dir: &Path) -> Value {
        assert_no_legacy_files(dir);
        let db = StateDb::open(dir).expect("state.db readable");
        db.with_conn(|conn| {
            let mut sessions = serde_json::Map::new();
            let mut wm_map: BTreeMap<String, u64> = BTreeMap::new();
            let mut wm_stmt = conn
                .prepare("SELECT session_id, high_watermark_seq FROM session_watermarks")
                .expect("prepare watermarks");
            for row in wm_stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .expect("query watermarks")
            {
                let (sid, wm) = row.expect("wm row");
                wm_map.insert(sid, i64_to_u64(wm));
            }
            let mut ev_map: BTreeMap<String, Vec<Value>> = BTreeMap::new();
            let mut ev_stmt = conn
                .prepare(
                    "SELECT session_id, event_json FROM session_events ORDER BY session_id ASC, seq ASC",
                )
                .expect("prepare events");
            for row in ev_stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .expect("query events")
            {
                let (sid, raw) = row.expect("event row");
                ev_map
                    .entry(sid)
                    .or_default()
                    .push(serde_json::from_str(&raw).expect("valid event_json"));
            }
            let mut all_sids: HashSet<String> = wm_map.keys().cloned().collect();
            all_sids.extend(ev_map.keys().cloned());
            for sid in all_sids {
                let wm = wm_map.get(&sid).copied().unwrap_or(0);
                let events = ev_map.remove(&sid).unwrap_or_default();
                sessions.insert(
                    sid,
                    serde_json::json!({
                        "high_watermark_seq": wm,
                        "events": events,
                    }),
                );
            }
            let mut grafts = serde_json::Map::new();
            let mut g_stmt = conn
                .prepare("SELECT client_scope, session_id FROM session_scope_grafts")
                .expect("prepare grafts");
            for row in g_stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .expect("query grafts")
            {
                let (scope, sid) = row.expect("graft row");
                grafts.insert(scope, Value::String(sid));
            }
            let mut out = serde_json::Map::new();
            out.insert("sessions".to_string(), Value::Object(sessions));
            if !grafts.is_empty() {
                out.insert("scope_grafts".to_string(), Value::Object(grafts));
            }
            Ok(Value::Object(out))
        })
        .expect("read state.db events")
    }

    fn seed_stream_db(
        dir: &Path,
        session_id: &str,
        prefix: &str,
        watermark: Option<u64>,
        count: usize,
    ) {
        let db = StateDb::open(dir).expect("open state.db for seeding");
        db.with_tx_io(|tx| {
            for i in 1..=count {
                let ev = SessionEvent {
                    seq: i as u64,
                    at: i as u64,
                    kind: SessionEventKind::UserTurn,
                    plane_id: None,
                    tool_name: None,
                    is_error: None,
                    subagent_session_id: None,
                    summary: format!("{prefix}-{i}"),
                    payload: None,
                };
                insert_session_event_row_tx(tx, session_id, &ev)?;
            }
            if let Some(wm) = watermark {
                upsert_watermark_tx(tx, session_id, wm)?;
            }
            Ok(())
        })
        .expect("seed events");
    }

    fn install_events_abort_trigger(dir: &Path) {
        let db = StateDb::open(dir).expect("open state.db for trigger");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER IF NOT EXISTS abort_session_events_insert
                 BEFORE INSERT ON session_events
                 BEGIN
                     SELECT RAISE(ABORT, 'injected session_events write failure');
                 END;",
            )
        })
        .expect("create abort trigger");
    }

    fn drop_events_abort_trigger(dir: &Path) {
        let db = StateDb::open(dir).expect("open state.db to drop trigger");
        db.with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER IF EXISTS abort_session_events_insert;")
        })
        .expect("drop abort trigger");
    }

    fn append_turn(book: &BranchBook, sid: &str, kind: SessionEventKind, summary: &str) -> u64 {
        book.append_session_event(sid, kind, None, None, None, None, summary.to_string(), None)
    }

    fn is_uuid_v4(s: &str) -> bool {
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() != 5 {
            return false;
        }
        let expected_lens = [8, 4, 4, 4, 12];
        if parts
            .iter()
            .zip(expected_lens)
            .any(|(p, len)| p.len() != len || !p.chars().all(|c| c.is_ascii_hexdigit()))
        {
            return false;
        }
        parts[2].starts_with('4') && matches!(parts[3].chars().next(), Some('8' | '9' | 'a' | 'b'))
    }

    #[test]
    fn event_types_serialize_with_exact_contract_casing_and_skip_none_fields() {
        let kinds = [
            (SessionEventKind::UserTurn, "user_turn"),
            (SessionEventKind::AssistantTurn, "assistant_turn"),
            (SessionEventKind::ToolSuspend, "tool_suspend"),
            (SessionEventKind::PlaneToolExecution, "plane_tool_execution"),
            (SessionEventKind::TopologyBound, "topology_bound"),
            (SessionEventKind::SessionPreempted, "session_preempted"),
        ];
        for (kind, expected) in kinds {
            let encoded = serde_json::to_value(&kind).expect("serialize kind");
            assert_eq!(encoded, Value::String(expected.to_string()));
            let decoded: SessionEventKind =
                serde_json::from_value(encoded).expect("deserialize kind");
            assert_eq!(decoded, kind);
        }

        let minimal = SessionEvent {
            seq: 1,
            at: 1_700_000_000_000,
            kind: SessionEventKind::UserTurn,
            plane_id: None,
            tool_name: None,
            is_error: None,
            subagent_session_id: None,
            summary: "hello".to_string(),
            payload: None,
        };
        let minimal_json = serde_json::to_value(&minimal).expect("serialize minimal event");
        assert_eq!(
            minimal_json,
            serde_json::json!({
                "seq": 1,
                "at": 1_700_000_000_000_u64,
                "kind": "user_turn",
                "summary": "hello",
            })
        );
        let roundtrip: SessionEvent =
            serde_json::from_value(minimal_json).expect("deserialize minimal event");
        assert_eq!(roundtrip, minimal);

        let full = SessionEvent {
            seq: 2,
            at: 1_700_000_000_001,
            kind: SessionEventKind::PlaneToolExecution,
            plane_id: Some("plane-c".to_string()),
            tool_name: Some("Read".to_string()),
            is_error: Some(true),
            subagent_session_id: Some("sub-1".to_string()),
            summary: "read failed".to_string(),
            payload: Some(serde_json::json!({ "code": 2 })),
        };
        let full_json = serde_json::to_value(&full).expect("serialize full event");
        assert_eq!(
            full_json,
            serde_json::json!({
                "seq": 2,
                "at": 1_700_000_000_001_u64,
                "kind": "plane_tool_execution",
                "planeId": "plane-c",
                "toolName": "Read",
                "isError": true,
                "subagentSessionId": "sub-1",
                "summary": "read failed",
                "payload": { "code": 2 },
            })
        );

        let batch = SessionSyncBatch {
            session_id: "sess-1".to_string(),
            since_seq: 1,
            latest_seq: 2,
            earliest_seq: 2,
            next_since_seq: 2,
            has_more: false,
            truncated: false,
            events: vec![full],
        };
        let batch_json = serde_json::to_value(&batch).expect("serialize batch");
        assert_eq!(batch_json["sessionId"], "sess-1");
        assert_eq!(batch_json["sinceSeq"], 1);
        assert_eq!(batch_json["latestSeq"], 2);
        assert_eq!(batch_json["earliestSeq"], 2);
        assert_eq!(batch_json["nextSinceSeq"], 2);
        assert_eq!(batch_json["hasMore"], false);
        assert_eq!(batch_json["truncated"], false);
        assert_eq!(batch_json["events"].as_array().map(Vec::len), Some(1));
        let batch_rt: SessionSyncBatch =
            serde_json::from_value(batch_json).expect("deserialize batch");
        assert_eq!(batch_rt, batch);
    }

    #[test]
    fn append_session_event_is_strictly_monotonic_persists_0600_and_recovers() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-mono", 1, 100));

        assert_eq!(book.latest_session_seq("sess-mono"), 0);
        assert_eq!(book.latest_session_seq("   "), 0);
        assert_eq!(book.latest_session_seq("unknown"), 0);

        assert_eq!(
            book.append_session_event(
                "   ",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "ignored".to_string(),
                None,
            ),
            0
        );
        assert_no_legacy_files(tmp.path());
        assert!(
            raw_events(tmp.path())["sessions"]
                .as_object()
                .expect("sessions map")
                .is_empty()
        );

        let s1 = book.append_session_event(
            " sess-mono ",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "first".to_string(),
            Some(serde_json::json!({ "turn": 1 })),
        );
        let s2 = book.append_session_event(
            "sess-mono",
            SessionEventKind::ToolSuspend,
            Some("plane-c".to_string()),
            Some("Bash".to_string()),
            None,
            Some("sub-a".to_string()),
            "suspend".to_string(),
            None,
        );
        let s3 = book.append_session_event(
            "sess-mono",
            SessionEventKind::AssistantTurn,
            None,
            None,
            Some(false),
            None,
            "done".to_string(),
            None,
        );
        assert_eq!((s1, s2, s3), (1, 2, 3));
        assert_eq!(book.latest_session_seq("sess-mono"), 3);
        assert_eq!(book.latest_session_seq("  sess-mono  "), 3);

        let other_seq = book.append_session_event(
            "sess-other",
            SessionEventKind::TopologyBound,
            Some("plane-b".to_string()),
            None,
            None,
            None,
            "bound".to_string(),
            None,
        );
        assert_eq!(other_seq, 1);

        let raw = raw_events(tmp.path());
        assert_eq!(raw["sessions"]["sess-mono"]["high_watermark_seq"], 3);
        assert_eq!(
            raw["sessions"]["sess-mono"]["events"]
                .as_array()
                .map(Vec::len),
            Some(3)
        );
        assert_eq!(raw["sessions"]["sess-other"]["high_watermark_seq"], 1);
        assert!(raw.get("scope_grafts").is_none());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(tmp.path().join(SESSION_EVENTS_FILE))
                .expect("stat state.db")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(reopened.latest_session_seq("sess-mono"), 3);
        assert_eq!(reopened.latest_session_seq("sess-other"), 1);

        let s4 = reopened.append_session_event(
            "sess-mono",
            SessionEventKind::SessionPreempted,
            None,
            None,
            None,
            None,
            "preempted".to_string(),
            None,
        );
        assert_eq!(s4, 4);
        assert_eq!(reopened.latest_session_seq("sess-mono"), 4);
        let batch = reopened
            .sync_session_events("sess-mono", 0, 10)
            .expect("sync after reopen");
        assert!(batch.events.iter().all(|e| e.at > 0));
        assert_eq!(
            batch.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
    }

    #[test]
    fn corrupted_events_file_falls_back_to_empty_without_panicking() {
        let tmp = tempdir().expect("tempdir");
        fs::write(tmp.path().join(SESSION_EVENTS_FILE), "{ not valid sqlite")
            .expect("write corrupt state.db");

        let book = BranchBook::new(tmp.path());
        assert_eq!(book.latest_session_seq("sess-recover"), 0);
        assert!(book.grafted_session_for_scope("scope-1").is_none());
        assert_eq!(
            book.append_session_event(
                "sess-recover",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "blocked-by-corrupt-db".to_string(),
                None,
            ),
            0
        );
        drop(book);
        fs::remove_file(tmp.path().join(SESSION_EVENTS_FILE)).expect("remove corrupt state.db");

        let recovered = BranchBook::new(tmp.path());
        recovered.put(branch("sess-recover", 1, 10));
        let seq = recovered.append_session_event(
            "sess-recover",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "fresh".to_string(),
            None,
        );
        assert_eq!(seq, 1);
    }

    #[test]
    fn unbounded_events_persist_2500_without_truncation_and_detect_explicit_pruning() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-cap", 1, 100));

        let total = 2_500usize;
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_tx_io(|tx| {
            for i in 1..=total {
                let ev = SessionEvent {
                    seq: i as u64,
                    at: i as u64,
                    kind: SessionEventKind::PlaneToolExecution,
                    plane_id: Some("plane-c".to_string()),
                    tool_name: Some("Bash".to_string()),
                    is_error: Some(false),
                    subagent_session_id: None,
                    summary: format!("ev-{i}"),
                    payload: None,
                };
                insert_session_event_row_tx(tx, "sess-cap", &ev)?;
            }
            upsert_watermark_tx(tx, "sess-cap", total as u64)?;
            Ok(())
        })
        .expect("bulk insert 2500 events");
        let appended = book.append_session_event(
            "sess-cap",
            SessionEventKind::PlaneToolExecution,
            Some("plane-c".to_string()),
            Some("Bash".to_string()),
            Some(false),
            None,
            "ev-2501".to_string(),
            None,
        );
        assert_eq!(appended, 2_501);
        let total = 2_501usize;

        assert_eq!(book.latest_session_seq("sess-cap"), total as u64);
        assert_no_legacy_files(tmp.path());
        let raw = raw_events(tmp.path());
        assert_eq!(
            raw["sessions"]["sess-cap"]["high_watermark_seq"],
            total as u64
        );
        assert_eq!(
            raw["sessions"]["sess-cap"]["events"]
                .as_array()
                .map(Vec::len),
            Some(total)
        );

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(reopened.latest_session_seq("sess-cap"), total as u64);
        let batch = reopened
            .sync_session_events("sess-cap", 0, 1_000)
            .expect("sync unbounded stream with limit > 500");
        assert_eq!(batch.events.len(), 500);
        assert!(batch.has_more);
        assert!(!batch.truncated);
        assert_eq!(batch.earliest_seq, 1);
        assert_eq!(batch.events.first().map(|e| e.seq), Some(1));
        assert_eq!(batch.events.last().map(|e| e.seq), Some(500));
        assert_eq!(batch.latest_seq, total as u64);
        assert_eq!(batch.next_since_seq, 500);

        let mut cursor = batch.next_since_seq;
        let mut collected = batch.events.len();
        loop {
            let page = reopened
                .sync_session_events("sess-cap", cursor, 500)
                .expect("follow-up page");
            assert_eq!(page.earliest_seq, 1);
            assert!(!page.truncated);
            if !page.events.is_empty() {
                assert_eq!(page.events.first().map(|e| e.seq), Some(cursor + 1));
            }
            collected += page.events.len();
            cursor = page.next_since_seq;
            if !page.has_more {
                break;
            }
        }
        assert_eq!(collected, total);
        assert_eq!(cursor, total as u64);

        // Explicitly prune rows 1..=5 via SQLite to verify gap/truncation detection.
        db.with_tx_io(|tx| {
            tx.execute(
                "DELETE FROM session_events WHERE session_id = 'sess-cap' AND seq <= 5",
                [],
            )
            .map_err(sqlite_io)?;
            Ok(())
        })
        .expect("prune early events");

        let exact_edge = reopened
            .sync_session_events("sess-cap", 5, 10)
            .expect("sync at earliest_seq - 1");
        assert_eq!(exact_edge.earliest_seq, 6);
        assert!(!exact_edge.truncated);
        assert_eq!(exact_edge.events.first().map(|e| e.seq), Some(6));

        let behind_edge = reopened
            .sync_session_events("sess-cap", 4, 10)
            .expect("sync before earliest_seq - 1");
        assert_eq!(behind_edge.earliest_seq, 6);
        assert!(behind_edge.truncated);

        let next = reopened.append_session_event(
            "sess-cap",
            SessionEventKind::AssistantTurn,
            None,
            None,
            None,
            None,
            "after-prune".to_string(),
            None,
        );
        assert_eq!(next, (total + 1) as u64);

        let stale_dir = tempdir().expect("stale tempdir");
        let stale_db = StateDb::open(stale_dir.path()).expect("open stale state.db");
        stale_db
            .with_tx_io(|tx| {
                let ev = SessionEvent {
                    seq: 9,
                    at: 100,
                    kind: SessionEventKind::UserTurn,
                    plane_id: None,
                    tool_name: None,
                    is_error: None,
                    subagent_session_id: None,
                    summary: "high".to_string(),
                    payload: None,
                };
                insert_session_event_row_tx(tx, "sess-stale", &ev)
            })
            .expect("seed stale event without watermark");
        let stale_book = BranchBook::new(stale_dir.path());
        assert_eq!(stale_book.latest_session_seq("sess-stale"), 9);
        assert_eq!(
            stale_book.append_session_event(
                "sess-stale",
                SessionEventKind::AssistantTurn,
                None,
                None,
                None,
                None,
                "next".to_string(),
                None,
            ),
            10
        );
    }

    #[test]
    fn ensure_external_session_handles_empty_latest_explicit_prefix_invalid_and_utf8() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());

        let long_hint = format!("  {}  ", "界".repeat(200));
        let auto_id = book.ensure_external_session(None, &long_hint);
        assert!(is_uuid_v4(&auto_id), "expected uuid v4, got {auto_id}");
        let auto_rec = book
            .resolve_session_selector(&auto_id)
            .expect("auto session persisted");
        assert_eq!(auto_rec.v, Some(2));
        assert_eq!(auto_rec.items, 0);
        assert_eq!(auto_rec.turn_items, Some(0));
        assert_eq!(auto_rec.chain, "");
        assert_eq!(
            auto_rec.opening.as_deref().map(|s| s.chars().count()),
            Some(EXTERNAL_OPENING_MAX_CHARS)
        );

        assert_eq!(book.ensure_external_session(Some(""), "ignored"), auto_id);
        assert_eq!(
            book.ensure_external_session(Some("   "), "ignored"),
            auto_id
        );
        assert_eq!(
            book.ensure_external_session(Some("latest"), "ignored"),
            auto_id
        );
        assert_eq!(
            book.ensure_external_session(Some("LATEST"), "ignored"),
            auto_id
        );

        let empty_dir = tempdir().expect("empty latest tempdir");
        let empty_book = BranchBook::new(empty_dir.path());
        let latest_created = empty_book.ensure_external_session(Some("latest"), "   ");
        assert!(is_uuid_v4(&latest_created));
        assert_eq!(
            empty_book
                .resolve_session_selector(&latest_created)
                .expect("persisted latest")
                .opening,
            None
        );

        let explicit = book.ensure_external_session(Some(" ext-mobile-01 "), "from mobile");
        assert_eq!(explicit, "ext-mobile-01");
        assert_eq!(
            book.ensure_external_session(Some("ext-mobile-01"), "duplicate"),
            "ext-mobile-01"
        );
        assert_eq!(
            book.ensure_external_session(Some("ext-mobile-"), "unique prefix"),
            "ext-mobile-01"
        );
        let size_before = book.size();
        assert_eq!(size_before, 2);

        let bad_id = book.ensure_external_session(Some("../escape"), "bad selector");
        assert!(is_uuid_v4(&bad_id));
        assert_ne!(bad_id, "../escape");

        let explicit_2 = book.ensure_external_session(Some("ext-mobile-02"), "second mobile");
        assert_eq!(explicit_2, "ext-mobile-02");
        let ambig_fallback = book.ensure_external_session(Some("ext-mobile-"), "ambiguous");
        assert!(is_uuid_v4(&ambig_fallback));
        assert_ne!(ambig_fallback, "ext-mobile-");

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert!(reopened.resolve_session_selector("ext-mobile-01").is_ok());
        assert!(reopened.resolve_session_selector("ext-mobile-02").is_ok());
        assert!(reopened.resolve_session_selector(&auto_id).is_ok());
        assert!(reopened.resolve_session_selector(&bad_id).is_ok());
        assert!(reopened.resolve_session_selector(&ambig_fallback).is_ok());
    }

    #[test]
    fn record_plane_tool_execution_creates_session_and_records_sanitized_fields() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());

        let (sid, seq1) = book.record_plane_tool_execution(
            None,
            " plane-c ",
            " Write ",
            "created main.rs",
            false,
            Some(" sub-worker-1 "),
            Some(serde_json::json!({ "path": "src/main.rs" })),
        );
        assert!(is_uuid_v4(&sid));
        assert_eq!(seq1, 1);

        let (sid2, seq2) = book.record_plane_tool_execution(
            Some(&sid),
            "   ",
            "   ",
            "blank optional fields",
            true,
            Some("   "),
            None,
        );
        assert_eq!(sid2, sid);
        assert_eq!(seq2, 2);

        let batch = book
            .sync_session_events(&sid, 0, 10)
            .expect("sync recorded executions");
        assert_eq!(batch.events.len(), 2);
        assert_eq!(batch.events[0].kind, SessionEventKind::PlaneToolExecution);
        assert_eq!(batch.events[0].plane_id.as_deref(), Some("plane-c"));
        assert_eq!(batch.events[0].tool_name.as_deref(), Some("Write"));
        assert_eq!(batch.events[0].is_error, Some(false));
        assert_eq!(
            batch.events[0].subagent_session_id.as_deref(),
            Some("sub-worker-1")
        );
        assert_eq!(batch.events[0].summary, "created main.rs");
        assert_eq!(
            batch.events[0].payload,
            Some(serde_json::json!({ "path": "src/main.rs" }))
        );

        assert_eq!(batch.events[1].kind, SessionEventKind::PlaneToolExecution);
        assert_eq!(batch.events[1].plane_id, None);
        assert_eq!(batch.events[1].tool_name, None);
        assert_eq!(batch.events[1].is_error, Some(true));
        assert_eq!(batch.events[1].subagent_session_id, None);
        assert_eq!(batch.events[1].payload, None);
    }

    #[test]
    fn sync_session_events_paginates_clamps_limits_sorts_and_handles_boundaries() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-sync-alpha", 1, 100));
        book.put(branch("sess-sync-beta", 2, 200));
        book.put(branch("sess-empty", 1, 50));

        assert_eq!(
            book.sync_session_events("missing", 0, 10).unwrap_err(),
            SessionSelectorError::NotFound("missing".to_string())
        );
        assert_eq!(
            book.sync_session_events("../bad", 0, 10).unwrap_err(),
            SessionSelectorError::InvalidSelector("../bad".to_string())
        );
        assert!(matches!(
            book.sync_session_events("sess-sync-", 0, 10),
            Err(SessionSelectorError::AmbiguousPrefix { .. })
        ));

        let empty_batch = book
            .sync_session_events("sess-empty", 5, 10)
            .expect("empty session sync");
        assert_eq!(empty_batch.session_id, "sess-empty");
        assert_eq!(empty_batch.since_seq, 5);
        assert_eq!(empty_batch.latest_seq, 0);
        assert_eq!(empty_batch.earliest_seq, 0);
        assert_eq!(empty_batch.next_since_seq, 0);
        assert!(!empty_batch.has_more);
        assert!(!empty_batch.truncated);
        assert!(empty_batch.events.is_empty());

        for i in 1..=5 {
            book.append_session_event(
                "sess-sync-beta",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                format!("msg-{i}"),
                None,
            );
        }

        let clamped_low = book
            .sync_session_events("latest", 0, 0)
            .expect("limit 0 clamps to 1");
        assert_eq!(clamped_low.session_id, "sess-sync-beta");
        assert_eq!(clamped_low.events.len(), 1);
        assert_eq!(clamped_low.events[0].seq, 1);
        assert!(clamped_low.has_more);
        assert_eq!(clamped_low.latest_seq, 5);
        assert_eq!(clamped_low.next_since_seq, 1);

        let page1 = book
            .sync_session_events("sess-sync-b", 1, 2)
            .expect("prefix page 1");
        assert_eq!(
            page1.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert!(page1.has_more);
        assert_eq!(page1.next_since_seq, 3);

        let page2 = book
            .sync_session_events("sess-sync-beta", page1.next_since_seq, 2)
            .expect("exact page 2");
        assert_eq!(
            page2.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert!(!page2.has_more);
        assert_eq!(page2.next_since_seq, 5);

        let caught_up = book
            .sync_session_events("sess-sync-beta", 5, 10)
            .expect("caught up");
        assert!(caught_up.events.is_empty());
        assert!(!caught_up.has_more);
        assert_eq!(caught_up.latest_seq, 5);
        assert_eq!(caught_up.next_since_seq, 5);

        let beyond = book
            .sync_session_events("sess-sync-beta", 99, 10)
            .expect("cursor beyond latest");
        assert!(beyond.events.is_empty());
        assert!(!beyond.has_more);
        assert_eq!(beyond.latest_seq, 5);
        assert_eq!(beyond.next_since_seq, 5);

        let unsorted_dir = tempdir().expect("unsorted tempdir");
        let unsorted_book = BranchBook::new(unsorted_dir.path());
        unsorted_book.put(branch("sess-unsorted", 1, 10));
        drop(unsorted_book);
        let unsorted_db = StateDb::open(unsorted_dir.path()).expect("open unsorted state.db");
        unsorted_db
            .with_tx_io(|tx| {
                for (seq, kind, summary) in [
                    (3_u64, SessionEventKind::AssistantTurn, "three"),
                    (1_u64, SessionEventKind::UserTurn, "one"),
                    (2_u64, SessionEventKind::ToolSuspend, "two"),
                ] {
                    let ev = SessionEvent {
                        seq,
                        at: seq * 10,
                        kind,
                        plane_id: None,
                        tool_name: None,
                        is_error: None,
                        subagent_session_id: None,
                        summary: summary.to_string(),
                        payload: None,
                    };
                    insert_session_event_row_tx(tx, "sess-unsorted", &ev)?;
                }
                upsert_watermark_tx(tx, "sess-unsorted", 3)?;
                Ok(())
            })
            .expect("write unsorted rows");
        let unsorted_reopened = BranchBook::new(unsorted_dir.path());
        let sorted = unsorted_reopened
            .sync_session_events("sess-unsorted", 0, 10)
            .expect("sorted output");
        assert_eq!(
            sorted.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn scope_grafts_bind_rebind_persist_clear_and_invalidate_on_drop_or_archive() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-a", 1, 100));
        book.put(branch("sess-b", 2, 200));
        book.put(branch("sess-c", 3, 300));

        assert!(book.grafted_session_for_scope("   ").is_none());
        assert!(book.grafted_session_for_scope("scope-mobile").is_none());

        assert_eq!(
            book.bind_client_scope_to_session("scope-mobile", "missing")
                .unwrap_err(),
            SessionSelectorError::NotFound("missing".to_string())
        );

        let bound_blank = book
            .bind_client_scope_to_session("   ", "latest")
            .expect("blank scope still resolves selector");
        assert_eq!(bound_blank, "sess-c");
        assert_no_legacy_files(tmp.path());
        assert!(raw_events(tmp.path()).get("scope_grafts").is_none());

        let bound1 = book
            .bind_client_scope_to_session(" scope-mobile ", "sess-a")
            .expect("bind scope-mobile -> sess-a");
        assert_eq!(bound1, "sess-a");
        assert_eq!(
            book.bind_client_scope_to_session("scope-mobile", "sess-a")
                .expect("idempotent rebind"),
            "sess-a"
        );
        let bound2 = book
            .bind_client_scope_to_session("scope-desktop", "latest")
            .expect("bind scope-desktop -> latest");
        assert_eq!(bound2, "sess-c");

        let rebind = book
            .bind_client_scope_to_session("scope-mobile", "sess-b")
            .expect("rebind scope-mobile -> sess-b");
        assert_eq!(rebind, "sess-b");
        assert_eq!(
            book.grafted_session_for_scope("scope-mobile")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );
        assert_eq!(
            book.bind_client_scope_to_session("scope-mobile", "missing")
                .unwrap_err(),
            SessionSelectorError::NotFound("missing".to_string())
        );
        assert_eq!(
            book.grafted_session_for_scope("scope-mobile")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );

        book.append_session_event(
            "sess-a",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "ev-a".to_string(),
            None,
        );
        book.append_session_event(
            "sess-b",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "ev-b".to_string(),
            None,
        );
        book.append_session_event(
            "sess-c",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "ev-c".to_string(),
            None,
        );

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-mobile")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-desktop")
                .map(|b| b.session_id),
            Some("sess-c".to_string())
        );

        reopened.drop_session("sess-b");
        assert!(reopened.grafted_session_for_scope("scope-mobile").is_none());
        assert_eq!(reopened.latest_session_seq("sess-b"), 0);
        assert_eq!(reopened.latest_session_seq("sess-a"), 1);
        assert_eq!(reopened.latest_session_seq("sess-c"), 1);

        reopened.archive("sess-c").expect("archive sess-c");
        assert!(
            reopened
                .grafted_session_for_scope("scope-desktop")
                .is_none()
        );
        assert_eq!(reopened.latest_session_seq("sess-c"), 0);

        reopened
            .bind_client_scope_to_session("scope-clear", "sess-a")
            .expect("bind scope-clear");
        reopened.clear_client_scope_graft("   ");
        reopened.clear_client_scope_graft("nonexistent-scope");
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-clear")
                .map(|b| b.session_id),
            Some("sess-a".to_string())
        );
        reopened.clear_client_scope_graft(" scope-clear ");
        assert!(reopened.grafted_session_for_scope("scope-clear").is_none());

        reopened.append_session_event(
            "sess-orphan",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "orphan".to_string(),
            None,
        );
        assert_eq!(reopened.latest_session_seq("sess-orphan"), 1);
        assert!(reopened.drop_session(" sess-orphan ").is_none());
        assert_eq!(reopened.latest_session_seq("sess-orphan"), 0);

        drop(reopened);
        let after_cleanup = BranchBook::new(tmp.path());
        assert_eq!(after_cleanup.latest_session_seq("sess-b"), 0);
        assert_eq!(after_cleanup.latest_session_seq("sess-c"), 0);
        assert_eq!(after_cleanup.latest_session_seq("sess-orphan"), 0);
        assert!(
            after_cleanup
                .grafted_session_for_scope("scope-mobile")
                .is_none()
        );
        assert!(
            after_cleanup
                .grafted_session_for_scope("scope-desktop")
                .is_none()
        );
        assert!(
            after_cleanup
                .grafted_session_for_scope("scope-clear")
                .is_none()
        );
        let raw = raw_events(tmp.path());
        assert!(raw.get("scope_grafts").is_none());
        assert_eq!(raw["sessions"]["sess-a"]["high_watermark_seq"], 1);
        assert!(raw["sessions"].get("sess-b").is_none());
        assert!(raw["sessions"].get("sess-c").is_none());
        assert!(raw["sessions"].get("sess-orphan").is_none());

        let stale_graft_dir = tempdir().expect("stale graft tempdir");
        let stale_book = BranchBook::new(stale_graft_dir.path());
        stale_book.put(branch("sess-gone", 1, 10));
        stale_book
            .bind_client_scope_to_session("scope-dangling", "sess-gone")
            .expect("bind dangling");
        drop(stale_book);
        let stale_db = StateDb::open(stale_graft_dir.path()).expect("open stale graft state.db");
        stale_db
            .with_tx_io(|tx| {
                tx.execute("DELETE FROM session_branches", [])
                    .map_err(sqlite_io)?;
                Ok(())
            })
            .expect("wipe session_branches externally");
        assert_no_legacy_files(stale_graft_dir.path());
        let dangling_reopened = BranchBook::new(stale_graft_dir.path());
        assert!(
            dangling_reopened
                .grafted_session_for_scope("scope-dangling")
                .is_none()
        );
    }

    #[test]
    fn retention_window_2049_reports_earliest_seq_and_truncated_accurately() {
        let tmp = tempdir().expect("tempdir");
        seed_stream_db(tmp.path(), "sess-2500", "u", Some(2_500), 2_500);
        seed_stream_db(tmp.path(), "sess-2049", "m", Some(2_049), 2_049);
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_tx_io(|tx| {
            // Explicitly delete seq = 1 to simulate historical compaction gap.
            tx.execute(
                "DELETE FROM session_events WHERE session_id = 'sess-2049' AND seq = 1",
                [],
            )
            .map_err(sqlite_io)?;
            upsert_watermark_tx(tx, "sess-empty-gap", 9)?;
            Ok(())
        })
        .expect("seed pruned and gap streams");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-2500", 1, 100));
        book.put(branch("sess-2049", 1, 100));

        let full_2500 = book
            .sync_session_events("sess-2500", 0, 10)
            .expect("sync unbounded 2500");
        assert_eq!(full_2500.earliest_seq, 1);
        assert_eq!(full_2500.latest_seq, 2_500);
        assert!(!full_2500.truncated);
        assert!(full_2500.has_more);
        assert_eq!(full_2500.events.first().map(|e| e.seq), Some(1));

        let from_zero = book
            .sync_session_events("sess-2049", 0, 10)
            .expect("sync from 0");
        assert_eq!(from_zero.earliest_seq, 2);
        assert_eq!(from_zero.latest_seq, 2049);
        assert!(from_zero.truncated);
        assert!(from_zero.has_more);
        assert_eq!(from_zero.events.first().map(|e| e.seq), Some(2));

        let from_one = book
            .sync_session_events("sess-2049", 1, 10)
            .expect("sync from 1");
        assert_eq!(from_one.earliest_seq, 2);
        assert_eq!(from_one.latest_seq, 2049);
        assert!(!from_one.truncated);
        assert_eq!(from_one.events.first().map(|e| e.seq), Some(2));

        let from_two = book
            .sync_session_events("sess-2049", 2, 10)
            .expect("sync from 2");
        assert_eq!(from_two.earliest_seq, 2);
        assert!(!from_two.truncated);
        assert_eq!(from_two.events.first().map(|e| e.seq), Some(3));

        let from_max = book
            .sync_session_events("sess-2049", u64::MAX, 10)
            .expect("sync from u64::MAX");
        assert_eq!(from_max.earliest_seq, 2);
        assert_eq!(from_max.latest_seq, 2049);
        assert!(!from_max.truncated);
        assert!(from_max.events.is_empty());

        drop(book);
        let reopened = BranchBook::new(tmp.path());
        let reopened_zero = reopened
            .sync_session_events("sess-2049", 0, 5)
            .expect("reopened sync from 0");
        assert_eq!(reopened_zero.earliest_seq, 2);
        assert!(reopened_zero.truncated);
        assert_eq!(reopened_zero.latest_seq, 2049);

        let gap_zero = reopened
            .sync_session_events("sess-empty-gap", 0, 10)
            .expect("sync empty gap from 0");
        assert_eq!(gap_zero.earliest_seq, 0);
        assert_eq!(gap_zero.latest_seq, 9);
        assert!(gap_zero.truncated);
        assert!(gap_zero.events.is_empty());
        let gap_caught_up = reopened
            .sync_session_events("sess-empty-gap", 9, 10)
            .expect("sync empty gap at latest");
        assert!(!gap_caught_up.truncated);
    }

    #[test]
    fn append_and_graft_write_failure_do_not_advance_memory_and_retry_reuses_seq() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-a", 1, 100));
        book.put(branch("sess-b", 1, 200));

        // Simulate SQLite write failure using a BEFORE INSERT trigger on session_events.
        install_events_abort_trigger(tmp.path());
        assert_eq!(
            book.append_session_event(
                "sess-first-fail",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "blocked-1".to_string(),
                None,
            ),
            0
        );
        assert_eq!(book.latest_session_seq("sess-first-fail"), 0);
        assert_eq!(
            book.sync_session_events("sess-first-fail", 0, 10)
                .unwrap_err(),
            SessionSelectorError::NotFound("sess-first-fail".to_string())
        );

        drop_events_abort_trigger(tmp.path());
        assert_eq!(
            book.append_session_event(
                "sess-first-fail",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "retry-1".to_string(),
                None,
            ),
            1
        );
        assert_eq!(
            book.append_session_event(
                "sess-first-fail",
                SessionEventKind::AssistantTurn,
                None,
                None,
                None,
                None,
                "ok-2".to_string(),
                None,
            ),
            2
        );
        book.bind_client_scope_to_session("scope-keep", "sess-a")
            .expect("bind scope-keep");

        // Trigger aborts subsequent appends without mutating already committed rows or watermarks.
        install_events_abort_trigger(tmp.path());
        assert_eq!(
            book.append_session_event(
                "sess-first-fail",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "blocked-3".to_string(),
                None,
            ),
            0
        );
        let (rec_sid, rec_seq) = book.record_plane_tool_execution(
            Some("sess-a"),
            "plane-c",
            "Read",
            "blocked-tool",
            false,
            None,
            None,
        );
        assert_eq!(rec_sid, "sess-a");
        assert_eq!(rec_seq, 0);
        assert_eq!(book.latest_session_seq("sess-first-fail"), 2);
        assert_eq!(book.latest_session_seq("sess-a"), 0);

        let before_retry = book
            .sync_session_events("sess-first-fail", 0, 10)
            .expect("sync unchanged stream");
        assert_eq!(
            before_retry
                .events
                .iter()
                .map(|e| e.seq)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(before_retry.latest_seq, 2);
        drop_events_abort_trigger(tmp.path());

        // Empty-DB external tool execution must roll back branch + event + watermark atomically.
        let empty_tmp = tempdir().expect("empty trigger tempdir");
        install_events_abort_trigger(empty_tmp.path());
        let empty_book = BranchBook::new(empty_tmp.path());
        let (_auto_sid, aborted_seq) = empty_book.record_plane_tool_execution(
            None,
            "plane-c",
            "Write",
            "blocked-on-empty-db",
            false,
            None,
            None,
        );
        assert_eq!(aborted_seq, 0);
        assert_eq!(empty_book.size(), 0);
        let empty_db = StateDb::open(empty_tmp.path()).expect("open empty trigger db");
        let counts: (i64, i64, i64) = empty_db
            .with_conn(|conn| {
                let b =
                    conn.query_row("SELECT COUNT(*) FROM session_branches", [], |r| r.get(0))?;
                let w =
                    conn.query_row("SELECT COUNT(*) FROM session_watermarks", [], |r| r.get(0))?;
                let e = conn.query_row("SELECT COUNT(*) FROM session_events", [], |r| r.get(0))?;
                Ok((b, w, e))
            })
            .expect("query empty db counts");
        assert_eq!(counts, (0, 0, 0));
        drop_events_abort_trigger(empty_tmp.path());
        let (ok_sid, ok_seq) = empty_book.record_plane_tool_execution(
            Some("ext-after-trigger"),
            "plane-c",
            "Write",
            "retry-after-trigger",
            false,
            None,
            None,
        );
        assert_eq!(ok_sid, "ext-after-trigger");
        assert_eq!(ok_seq, 1);
        assert_eq!(empty_book.size(), 1);
        assert_no_legacy_files(empty_tmp.path());

        // Obstructing state.db with a directory blocks graft mutations without drifting memory.
        let db_path = tmp.path().join(SESSION_EVENTS_FILE);
        let backup_path = tmp.path().join("state.db.bak");
        fs::rename(&db_path, &backup_path).expect("backup state.db");
        fs::create_dir(&db_path).expect("obstruct state.db");

        let err_keep = book
            .bind_client_scope_to_session("scope-keep", "sess-b")
            .expect_err("obstructed state.db must fail scope rebind");
        assert!(err_keep.to_string().contains("graft"), "err={err_keep}");
        let err_new = book
            .bind_client_scope_to_session("scope-new", "sess-b")
            .expect_err("obstructed state.db must fail scope bind");
        assert!(err_new.to_string().contains("graft"), "err={err_new}");
        assert_eq!(
            book.grafted_session_for_scope("scope-keep")
                .map(|b| b.session_id),
            Some("sess-a".to_string())
        );
        assert!(book.grafted_session_for_scope("scope-new").is_none());

        book.clear_client_scope_graft("scope-keep");
        assert_eq!(
            book.grafted_session_for_scope("scope-keep")
                .map(|b| b.session_id),
            Some("sess-a".to_string())
        );
        book.clear_session_events_and_grafts("sess-first-fail");

        fs::remove_dir(&db_path).expect("unblock state.db");
        fs::rename(&backup_path, &db_path).expect("restore state.db");
        assert_eq!(book.latest_session_seq("sess-first-fail"), 2);
        assert_eq!(
            book.append_session_event(
                "sess-first-fail",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "retry-3".to_string(),
                None,
            ),
            3
        );
        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(reopened.latest_session_seq("sess-first-fail"), 3);
        let batch = reopened
            .sync_session_events("sess-first-fail", 0, 10)
            .expect("sync after retry and reopen");
        assert_eq!(
            batch.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-keep")
                .map(|b| b.session_id),
            Some("sess-a".to_string())
        );
        assert!(reopened.grafted_session_for_scope("scope-new").is_none());
        assert_no_legacy_files(tmp.path());
    }

    #[test]
    fn sync_and_bind_support_first_turn_event_only_session_without_branch() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-first-other", 1, 100));

        assert_eq!(
            book.append_session_event(
                "sess-first",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "turn-1".to_string(),
                None,
            ),
            1
        );
        assert_eq!(
            book.append_session_event(
                "latest",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "literal-latest-event-only".to_string(),
                None,
            ),
            1
        );

        let exact = book
            .sync_session_events("  sess-first  ", 0, 10)
            .expect("exact event-only id beats branch prefix");
        assert_eq!(exact.session_id, "sess-first");
        assert_eq!(exact.earliest_seq, 1);
        assert_eq!(exact.latest_seq, 1);
        assert!(!exact.truncated);
        assert_eq!(exact.events.len(), 1);
        assert_eq!(exact.events[0].summary, "turn-1");

        assert_eq!(
            book.sync_session_events("latest", 0, 10)
                .expect("latest still resolves branch only")
                .session_id,
            "sess-first-other"
        );
        assert_eq!(
            book.append_session_event(
                "sess-only",
                SessionEventKind::UserTurn,
                None,
                None,
                None,
                None,
                "only".to_string(),
                None,
            ),
            1
        );
        assert_eq!(
            book.sync_session_events("sess-on", 0, 10).unwrap_err(),
            SessionSelectorError::NotFound("sess-on".to_string())
        );

        let blank_bound = book
            .bind_client_scope_to_session("   ", "sess-first")
            .expect("blank scope resolves event-only session");
        assert_eq!(blank_bound, "sess-first");
        let raw_before = raw_events(tmp.path());
        assert!(raw_before.get("scope_grafts").is_none());

        let bound = book
            .bind_client_scope_to_session("scope-first", "sess-first")
            .expect("bind event-only session");
        assert_eq!(bound, "sess-first");
        assert!(book.grafted_session_for_scope("scope-first").is_none());
        assert_eq!(
            raw_events(tmp.path())["scope_grafts"]["scope-first"].as_str(),
            Some("sess-first")
        );

        book.put(branch("sess-first", 1, 200));
        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-first")
                .map(|b| b.session_id),
            Some("sess-first".to_string())
        );

        let empty_dir = tempdir().expect("empty latest event-only tempdir");
        let empty_book = BranchBook::new(empty_dir.path());
        empty_book.append_session_event(
            "latest",
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "no-branch".to_string(),
            None,
        );
        assert_eq!(
            empty_book.sync_session_events("latest", 0, 10).unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
        assert_eq!(
            empty_book
                .bind_client_scope_to_session("scope-x", "LATEST")
                .unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
    }

    #[test]
    fn migrate_session_events_transfers_atomically_merges_and_rolls_back_on_failure() {
        let noop_dir = tempdir().expect("noop tempdir");
        let noop_book = BranchBook::new(noop_dir.path());
        noop_book
            .migrate_session_events("", "new")
            .expect("blank old");
        noop_book
            .migrate_session_events("old", "  ")
            .expect("blank new");
        noop_book
            .migrate_session_events("same", "same")
            .expect("equal ids");
        noop_book
            .migrate_session_events("absent-old", "absent-new")
            .expect("absent old");
        assert!(!noop_dir.path().join(SESSION_EVENTS_FILE).exists());
        assert_no_legacy_files(noop_dir.path());

        let tmp = tempdir().expect("tempdir");
        seed_stream_db(tmp.path(), "sess-old", "old", Some(2_047), 2_047);
        seed_stream_db(tmp.path(), "sess-cap-old", "cap-old", Some(2_047), 2_047);
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_tx_io(|tx| {
            let wm_ev = SessionEvent {
                seq: 5,
                at: 50,
                kind: SessionEventKind::UserTurn,
                plane_id: None,
                tool_name: None,
                is_error: None,
                subagent_session_id: None,
                summary: "wm-old".to_string(),
                payload: None,
            };
            insert_session_event_row_tx(tx, "sess-wm-old", &wm_ev)?;
            upsert_watermark_tx(tx, "sess-wm-old", 9)?;
            upsert_watermark_tx(tx, "sess-wm-only-old", 7)?;
            let old_for_new_wm = SessionEvent {
                seq: 1,
                at: 60,
                kind: SessionEventKind::UserTurn,
                plane_id: None,
                tool_name: None,
                is_error: None,
                subagent_session_id: None,
                summary: "from-old".to_string(),
                payload: None,
            };
            insert_session_event_row_tx(tx, "sess-old-to-wm-target", &old_for_new_wm)?;
            upsert_watermark_tx(tx, "sess-wm-only-new", 10)?;
            Ok(())
        })
        .expect("seed watermark old");

        let book = BranchBook::new(tmp.path());
        for sid in [
            "sess-old",
            "sess-new",
            "sess-b",
            "sess-merge-old",
            "sess-merge-new",
            "sess-wm-old",
            "sess-wm-new",
            "sess-wm-only-old",
            "sess-wm-only-dest",
            "sess-old-to-wm-target",
            "sess-wm-only-new",
            "sess-cap-old",
            "sess-cap-new",
            "sess-graft-only",
        ] {
            book.put(branch(sid, 1, 100));
        }

        fn pairs(batch: &SessionSyncBatch) -> Vec<(u64, &str)> {
            batch
                .events
                .iter()
                .map(|e| (e.seq, e.summary.as_str()))
                .collect()
        }

        // Empty target preserves exact seq/earliest_seq and moves all matching grafts without affecting B.
        for i in 2_048..=2_049 {
            assert_eq!(
                append_turn(
                    &book,
                    "sess-old",
                    SessionEventKind::UserTurn,
                    &format!("old-{i}")
                ),
                i as u64
            );
        }
        append_turn(&book, "sess-b", SessionEventKind::UserTurn, "b-1");
        for (scope, sid) in [
            ("scope-1", "sess-old"),
            ("scope-2", "sess-old"),
            ("scope-b", "sess-b"),
        ] {
            book.bind_client_scope_to_session(scope, sid)
                .expect("bind scope");
        }

        install_events_abort_trigger(tmp.path());
        assert!(book.migrate_session_events("sess-old", "sess-new").is_err());
        assert_eq!(book.latest_session_seq("sess-old"), 2049);
        assert_eq!(book.latest_session_seq("sess-new"), 0);
        for scope in ["scope-1", "scope-2"] {
            assert_eq!(
                book.grafted_session_for_scope(scope).map(|b| b.session_id),
                Some("sess-old".to_string())
            );
        }

        drop_events_abort_trigger(tmp.path());
        book.migrate_session_events(" sess-old ", " sess-new ")
            .expect("migrate to empty target");
        assert_eq!(book.latest_session_seq("sess-old"), 0);
        let moved = book
            .sync_session_events("sess-new", 0, 10)
            .expect("sync migrated stream");
        assert_eq!(moved.earliest_seq, 1);
        assert_eq!(moved.latest_seq, 2049);
        assert!(!moved.truncated);
        for scope in ["scope-1", "scope-2"] {
            assert_eq!(
                book.grafted_session_for_scope(scope).map(|b| b.session_id),
                Some("sess-new".to_string())
            );
        }
        assert_eq!(
            book.grafted_session_for_scope("scope-b")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );
        assert_eq!(book.latest_session_seq("sess-b"), 1);

        // Old stream stays authoritative prefix; target events continue numbering after it.
        for label in ["n1", "n2", "n3"] {
            append_turn(&book, "sess-merge-new", SessionEventKind::UserTurn, label);
        }
        for label in ["o1", "o2"] {
            append_turn(
                &book,
                "sess-merge-old",
                SessionEventKind::AssistantTurn,
                label,
            );
        }
        book.bind_client_scope_to_session("scope-merge", "sess-merge-old")
            .expect("bind scope-merge");
        book.migrate_session_events("sess-merge-old", "sess-merge-new")
            .expect("migrate into non-empty target");
        let merged = book
            .sync_session_events("sess-merge-new", 0, 20)
            .expect("sync merged");
        assert_eq!(
            pairs(&merged),
            vec![(1, "o1"), (2, "o2"), (3, "n1"), (4, "n2"), (5, "n3")]
        );
        let merge_delta = book
            .sync_session_events("sess-merge-new", 2, 20)
            .expect("sync merged from old cursor");
        assert!(!merge_delta.truncated);
        assert_eq!(merge_delta.earliest_seq, 1);
        assert_eq!(merge_delta.latest_seq, 5);
        assert_eq!(pairs(&merge_delta), vec![(3, "n1"), (4, "n2"), (5, "n3")]);
        assert_eq!(
            append_turn(&book, "sess-merge-new", SessionEventKind::UserTurn, "n6"),
            6
        );
        assert_eq!(book.latest_session_seq("sess-merge-old"), 0);
        assert_eq!(
            book.grafted_session_for_scope("scope-merge")
                .map(|b| b.session_id),
            Some("sess-merge-new".to_string())
        );

        // Graft-only migration without events.
        book.bind_client_scope_to_session("scope-only", "sess-graft-only")
            .expect("bind graft-only");
        book.migrate_session_events("sess-graft-only", "sess-new")
            .expect("migrate graft-only");
        assert_eq!(
            book.grafted_session_for_scope("scope-only")
                .map(|b| b.session_id),
            Some("sess-new".to_string())
        );

        // High watermark on old stream is preserved; target event continues after watermark.
        append_turn(&book, "sess-wm-new", SessionEventKind::UserTurn, "wm-new");
        book.migrate_session_events("sess-wm-old", "sess-wm-new")
            .expect("migrate high watermark");
        let wm_batch = book
            .sync_session_events("sess-wm-new", 0, 10)
            .expect("sync wm batch");
        assert_eq!(pairs(&wm_batch), vec![(5, "wm-old"), (10, "wm-new")]);
        assert_eq!(wm_batch.latest_seq, 10);
        let wm_delta = book
            .sync_session_events("sess-wm-new", 5, 10)
            .expect("sync wm from old cursor");
        assert!(!wm_delta.truncated);
        assert_eq!(pairs(&wm_delta), vec![(10, "wm-new")]);
        assert_eq!(
            append_turn(
                &book,
                "sess-wm-new",
                SessionEventKind::AssistantTurn,
                "wm-next"
            ),
            11
        );

        // Merged stream beyond 2048 retains full history with zero truncation.
        for i in 1..=5 {
            append_turn(
                &book,
                "sess-cap-new",
                SessionEventKind::UserTurn,
                &format!("cap-new-{i}"),
            );
        }
        assert_eq!(
            append_turn(
                &book,
                "sess-cap-old",
                SessionEventKind::AssistantTurn,
                "cap-old-2048",
            ),
            2_048
        );
        book.migrate_session_events("sess-cap-old", "sess-cap-new")
            .expect("migrate unbounded merge");
        let cap_batch = book
            .sync_session_events("sess-cap-new", 0, 10)
            .expect("sync unbounded merge");
        assert_eq!(cap_batch.earliest_seq, 1);
        assert_eq!(cap_batch.latest_seq, 2_053);
        assert!(!cap_batch.truncated);
        assert_eq!(
            cap_batch
                .events
                .first()
                .map(|e| (e.seq, e.summary.as_str())),
            Some((1, "cap-old-1"))
        );
        let cap_delta = book
            .sync_session_events("sess-cap-new", 2_048, 10)
            .expect("sync unbounded merge from old cursor");
        assert!(!cap_delta.truncated);
        assert_eq!(
            pairs(&cap_delta),
            vec![
                (2049, "cap-new-1"),
                (2050, "cap-new-2"),
                (2051, "cap-new-3"),
                (2052, "cap-new-4"),
                (2053, "cap-new-5"),
            ]
        );
        assert_eq!(book.latest_session_seq("sess-cap-old"), 0);

        // Watermark-only old stream migrates its watermark to an empty target.
        book.migrate_session_events("sess-wm-only-old", "sess-wm-only-dest")
            .expect("migrate watermark-only old stream");
        assert_eq!(book.latest_session_seq("sess-wm-only-old"), 0);
        assert_eq!(book.latest_session_seq("sess-wm-only-dest"), 7);

        // Migrating into a watermark-only target preserves the higher target watermark.
        book.migrate_session_events("sess-old-to-wm-target", "sess-wm-only-new")
            .expect("migrate into watermark-only target");
        assert_eq!(book.latest_session_seq("sess-old-to-wm-target"), 0);
        assert_eq!(book.latest_session_seq("sess-wm-only-new"), 10);
        let new_wm_batch = book
            .sync_session_events("sess-wm-only-new", 0, 10)
            .expect("sync watermark-only target");
        assert_eq!(new_wm_batch.latest_seq, 10);
        assert_eq!(pairs(&new_wm_batch), vec![(1, "from-old")]);

        drop(book);
        let final_book = BranchBook::new(tmp.path());
        assert_eq!(
            final_book
                .grafted_session_for_scope("scope-1")
                .map(|b| b.session_id),
            Some("sess-new".to_string())
        );
        assert_eq!(
            final_book
                .grafted_session_for_scope("scope-only")
                .map(|b| b.session_id),
            Some("sess-new".to_string())
        );
        assert_eq!(
            final_book
                .grafted_session_for_scope("scope-merge")
                .map(|b| b.session_id),
            Some("sess-merge-new".to_string())
        );
        assert_eq!(final_book.latest_session_seq("sess-merge-new"), 6);
        assert_eq!(final_book.latest_session_seq("sess-old"), 0);
        assert_eq!(final_book.latest_session_seq("sess-merge-old"), 0);
        assert_eq!(final_book.latest_session_seq("sess-wm-new"), 11);
        assert_eq!(final_book.latest_session_seq("sess-wm-only-old"), 0);
        assert_eq!(final_book.latest_session_seq("sess-wm-only-dest"), 7);
        assert_eq!(final_book.latest_session_seq("sess-old-to-wm-target"), 0);
        assert_eq!(final_book.latest_session_seq("sess-wm-only-new"), 10);
        assert_eq!(final_book.latest_session_seq("sess-cap-new"), 2_053);
        assert_no_legacy_files(tmp.path());
    }

    #[test]
    fn transcripts_and_plane_bindings_persist_in_sqlite_without_legacy_files() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-p1", 1, 100));
        book.put(branch("sess-p2", 1, 200));

        book.record_transcript(
            "sess-p1",
            &[serde_json::json!({ "role": "user", "content": "hi" })],
        );
        book.append_transcript_messages(
            "sess-p1",
            &[serde_json::json!({ "role": "assistant", "content": "hello" })],
        );
        book.record_transcript(
            "sess-p2",
            &[serde_json::json!({ "role": "user", "content": "other" })],
        );
        assert!(book.clear_transcript("sess-p2"));
        assert!(!book.clear_transcript("sess-p2"));

        let b1 = book
            .set_plane_binding("sess-p1", Some("cfp-1"), &[])
            .expect("set binding p1");
        assert_eq!(b1.client_session_fp.as_deref(), Some("cfp-1"));
        let b2 = book
            .set_plane_binding("sess-p2", Some("cfp-2"), &[])
            .expect("set binding p2");
        assert_eq!(b2.client_session_fp.as_deref(), Some("cfp-2"));
        assert!(book.clear_plane_binding("sess-p2").expect("clear p2"));
        assert!(!book.clear_plane_binding("sess-p2").expect("clear p2 again"));

        drop(book);
        assert_no_legacy_files(tmp.path());
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(reopened.session_transcript("sess-p1").len(), 2);
        assert!(reopened.session_transcript("sess-p2").is_empty());
        assert_eq!(
            reopened
                .plane_binding_for_client("cfp-1")
                .map(|b| b.session_id),
            Some("sess-p1".to_string())
        );
        assert!(reopened.plane_binding("sess-p2").is_none());
    }

    #[test]
    fn subagent_branches_persist_identity_exclude_latest_and_survive_parent_delete_and_restart() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());

        let mut parent = branch("parent-p", 2, 100);
        parent.reply = "parent-turn".to_string();
        let main_x = branch("main-x", 3, 200);
        let mut sub_s = branch("sub-s", 5, 500);
        sub_s.kept = Some(true);

        book.put(parent);
        book.put(main_x);
        book.put_subagent(sub_s, "parent-p");
        assert_eq!(
            book.append_session_event(
                "parent-p",
                SessionEventKind::AssistantTurn,
                Some("plane-c".to_string()),
                None,
                None,
                Some("sub-s".to_string()),
                "subagent done".to_string(),
                None,
            ),
            1
        );

        let assert_selectors = |b: &BranchBook, expected_main: &str, expected_sub_at: i64| {
            assert_eq!(
                b.resolve_session_selector("latest")
                    .expect("latest branch")
                    .session_id,
                expected_main
            );
            assert_eq!(
                b.sync_session_events("latest", 0, 10)
                    .expect("latest events")
                    .session_id,
                expected_main
            );
            assert_eq!(
                b.bind_client_scope_to_session("scope-lat", "latest")
                    .expect("latest bind"),
                expected_main
            );
            assert_eq!(
                b.ensure_external_session(Some("latest"), "hint"),
                expected_main
            );

            let exact = b.resolve_session_selector("sub-s").expect("explicit sub-s");
            assert_eq!(exact.session_id, "sub-s");
            assert_eq!(exact.at, expected_sub_at);
            let prefix = b.resolve_session_selector("sub-").expect("prefix sub-");
            assert_eq!(prefix.session_id, "sub-s");
            assert_eq!(prefix.at, expected_sub_at);
            assert_eq!(
                b.sync_session_events("sub-s", 0, 10)
                    .expect("explicit sub events")
                    .session_id,
                "sub-s"
            );
            assert_eq!(
                b.sync_session_events("sub-", 0, 10)
                    .expect("prefix sub events")
                    .session_id,
                "sub-s"
            );
        };

        assert_eq!(book.size(), 3);
        assert_eq!(book.all().len(), 3);
        assert_selectors(&book, "main-x", 500);
        // Parent's own timestamp stays untouched when subagent event is recorded on its ledger.
        assert_eq!(
            book.resolve_session_selector("parent-p")
                .expect("parent-p")
                .at,
            100
        );

        let read_raw_branch_json = |sid: &str| -> Value {
            let db = StateDb::open(tmp.path()).expect("open state.db");
            let raw: String = db
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT record_json FROM session_branches WHERE session_id = ?1 ORDER BY ord DESC LIMIT 1",
                        params![sid],
                        |row| row.get(0),
                    )
                })
                .expect("query raw branch");
            serde_json::from_str(&raw).expect("valid branch json")
        };
        assert_eq!(
            read_raw_branch_json("sub-s")
                .get(INTERNAL_PARENT_SESSION_FIELD)
                .and_then(Value::as_str),
            Some("parent-p")
        );
        assert!(
            read_raw_branch_json("main-x")
                .get(INTERNAL_PARENT_SESSION_FIELD)
                .is_none()
        );
        assert!(
            read_raw_branch_json("parent-p")
                .get(INTERNAL_PARENT_SESSION_FIELD)
                .is_none()
        );

        // Cold restart keeps subagent excluded with its real timestamp intact.
        drop(book);
        let reopened = BranchBook::new(tmp.path());
        assert_selectors(&reopened, "main-x", 500);

        // Subsequent plain put and clear_kept keep subagent identity sticky.
        let mut sub_updated = branch("sub-s", 6, 900);
        sub_updated.kept = Some(true);
        reopened.put(sub_updated);
        reopened.clear_kept("sub-s");
        assert_eq!(
            reopened
                .resolve_session_selector("sub-s")
                .expect("sub-s cleared")
                .kept,
            None
        );
        // Blank or self-referencing put_subagent must not erase an existing parent link.
        reopened.put_subagent(branch("sub-s", 7, 900), "   ");
        reopened.put_subagent(branch("sub-s", 8, 900), "sub-s");
        assert_eq!(
            read_raw_branch_json("sub-s")
                .get(INTERNAL_PARENT_SESSION_FIELD)
                .and_then(Value::as_str),
            Some("parent-p")
        );

        // Deleting parent removes parent's session_events (including subagent_session_id),
        // yet cold-restarted BranchBook still excludes sub-s from latest.
        assert!(reopened.drop_session("parent-p").is_some());
        assert_eq!(reopened.latest_session_seq("parent-p"), 0);
        drop(reopened);
        let after_parent_delete = BranchBook::new(tmp.path());
        assert_eq!(
            after_parent_delete
                .resolve_session_selector("parent-p")
                .unwrap_err(),
            SessionSelectorError::NotFound("parent-p".to_string())
        );
        assert_selectors(&after_parent_delete, "main-x", 900);

        // A new main branch advances latest even when its timestamp is older than sub-s.
        after_parent_delete.put(branch("main-new", 1, 700));
        drop(after_parent_delete);
        let after_new_main = BranchBook::new(tmp.path());
        assert_selectors(&after_new_main, "main-new", 900);

        // Deleting sub-s and recreating the same id as a normal main branch allows latest to pick it.
        assert!(after_new_main.drop_session("sub-s").is_some());
        after_new_main.put(branch("sub-s", 2, 1_000));
        assert_eq!(
            after_new_main
                .resolve_session_selector("latest")
                .expect("recreated main")
                .session_id,
            "sub-s"
        );
        assert_no_legacy_files(tmp.path());
    }

    #[test]
    fn subagent_only_book_rejects_latest_avoids_hijack_and_rolls_back_on_write_failure() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put_subagent(branch("orphan-sub", 3, 900), "missing-parent");
        drop(book);

        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened.resolve_session_selector("latest").unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
        assert_eq!(
            reopened.sync_session_events("latest", 0, 10).unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
        assert_eq!(
            reopened
                .bind_client_scope_to_session("scope-orphan", "latest")
                .unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
        assert_eq!(
            reopened
                .resolve_session_selector("orphan-sub")
                .expect("explicit orphan")
                .at,
            900
        );
        assert_eq!(
            reopened
                .resolve_session_selector("orphan-")
                .expect("prefix orphan")
                .session_id,
            "orphan-sub"
        );

        // Write failure on session_branches must not mutate memory state.
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_branch_insert
                 BEFORE INSERT ON session_branches
                 BEGIN
                     SELECT RAISE(ABORT, 'injected branch write failure');
                 END;",
            )
        })
        .expect("install branch trigger");
        reopened.put_subagent(branch("fail-sub", 1, 9_999), "missing-parent");
        assert_eq!(reopened.size(), 1);
        assert_eq!(
            reopened.resolve_session_selector("fail-sub").unwrap_err(),
            SessionSelectorError::NotFound("fail-sub".to_string())
        );
        assert_eq!(
            reopened.resolve_session_selector("latest").unwrap_err(),
            SessionSelectorError::NotFound("latest".to_string())
        );
        db.with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_branch_insert;"))
            .expect("drop branch trigger");

        // External creation and plane tool logging with latest/None must allocate a new main session.
        let (tool_sid, seq) = reopened.record_plane_tool_execution(
            None,
            "plane-c",
            "Read",
            "orphan tool call",
            false,
            Some("orphan-sub"),
            None,
        );
        assert_eq!(seq, 1);
        assert!(
            is_uuid_v4(&tool_sid),
            "expected new main uuid, got {tool_sid}"
        );
        assert_ne!(tool_sid, "orphan-sub");
        assert_eq!(
            reopened
                .resolve_session_selector("latest")
                .expect("latest promoted to new main")
                .session_id,
            tool_sid
        );

        // Duplicate historical rows where only one carries the internal parent marker stay excluded.
        let dup_dir = tempdir().expect("dup tempdir");
        let dup_db = StateDb::open(dup_dir.path()).expect("open dup state.db");
        dup_db
            .with_tx_io(|tx| {
                let marked = StoredBranch {
                    record: branch("dup-sub", 1, 100),
                    parent_session_id: Some("ghost-parent".to_string()),
                };
                let marked_json = serialize_branch_json(&marked)?;
                tx.execute(
                    "INSERT INTO session_branches (session_id, record_json) VALUES (?1, ?2)",
                    params!["dup-sub", &marked_json],
                )
                .map_err(sqlite_io)?;
                insert_branch_tx(tx, &branch("dup-sub", 9, 5_000))?;
                insert_branch_tx(tx, &branch("dup-main", 1, 200))?;
                Ok(())
            })
            .expect("seed duplicate subagent rows");
        let dup_book = BranchBook::new(dup_dir.path());
        assert_eq!(
            dup_book
                .resolve_session_selector("latest")
                .expect("dup latest excludes dup-sub")
                .session_id,
            "dup-main"
        );
        assert_eq!(
            dup_book
                .resolve_session_selector("dup-sub")
                .expect("explicit dup-sub")
                .at,
            5_000
        );

        // Blank or self-referencing parent on a fresh branch never marks it as a subagent.
        dup_book.put_subagent(branch("blank-parent-main", 1, 6_000), "   ");
        assert_eq!(
            dup_book
                .resolve_session_selector("latest")
                .expect("blank parent remains main")
                .session_id,
            "blank-parent-main"
        );
        dup_book.put_subagent(branch("self-ref-main", 1, 7_000), "self-ref-main");
        assert_eq!(
            dup_book
                .resolve_session_selector("latest")
                .expect("self ref remains main")
                .session_id,
            "self-ref-main"
        );
        assert_no_legacy_files(tmp.path());
        assert_no_legacy_files(dup_dir.path());
    }

    #[test]
    fn resolve_and_resolve_by_session_id_cover_ownership_busy_and_invalid() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let chain = vec!["h0".to_string(), "h1".to_string(), "h2".to_string()];
        let legacy_chain = vec!["l0".to_string(), "l1".to_string(), "l2".to_string()];

        let mut other = branch("sess-other", 10, 100);
        other.turn_items = Some(1);
        other.chain = "h1".to_string();
        other.client_session_fp = Some("fp-other".to_string());
        book.put(other);

        let mut unowned_busy = branch("sess-busy", 9, 200);
        unowned_busy.turn_items = Some(1);
        unowned_busy.chain = "h1".to_string();
        book.put(unowned_busy);

        let mut unowned_free = branch("sess-free", 5, 300);
        unowned_free.turn_items = Some(1);
        unowned_free.chain = "h1".to_string();
        book.put(unowned_free);

        let mut owned_v2 = branch("sess-owned", 4, 400);
        owned_v2.turn_items = Some(1);
        owned_v2.chain = "h1".to_string();
        owned_v2.client_session_fp = Some("fp-me".to_string());
        book.put(owned_v2);

        let mut legacy = branch("sess-legacy", 2, 500);
        legacy.v = None;
        legacy.turn_items = None;
        legacy.items = 1;
        legacy.chain = "l1".to_string();
        book.put(legacy);

        let mut mismatch = branch("sess-miss", 99, 999);
        mismatch.chain = "wrong".to_string();
        mismatch.client_session_fp = Some("fp-me".to_string());
        book.put(mismatch);

        // Owned record beats higher-item unowned record; other-owner and busy unowned are excluded.
        let got = book
            .resolve(
                &chain,
                &legacy_chain,
                "fp-me",
                |sid| {
                    if sid == "sess-free" {
                        "fp-active".to_string()
                    } else {
                        String::new()
                    }
                },
                |sid| sid == "sess-busy",
            )
            .expect("resolve owned");
        assert_eq!(got.session_id, "sess-owned");

        // Without client fp, highest items matching chain wins (including legacy branches).
        let got_any = book
            .resolve(&chain, &legacy_chain, "", |_| String::new(), |_| false)
            .expect("resolve without fp");
        assert_eq!(got_any.session_id, "sess-other");

        let only_legacy = book
            .resolve(&[], &legacy_chain, "fp-me", |_| String::new(), |_| false)
            .expect("resolve legacy");
        assert_eq!(only_legacy.session_id, "sess-legacy");

        // resolve_by_session_id (attach-by-id) covers ok, trimmed, missing, busy, and invalid ids.
        assert_eq!(
            book.resolve_by_session_id(" sess-owned ", |_| false)
                .expect("ok trimmed")
                .map(|b| b.session_id),
            Some("sess-owned".to_string())
        );
        assert_eq!(
            book.resolve_by_session_id("sess-absent", |_| false)
                .expect("not found returns None")
                .map(|b| b.session_id),
            None
        );
        assert_eq!(
            book.resolve_by_session_id("sess-owned", |sid| sid == "sess-owned")
                .unwrap_err(),
            SessionAttachError::Busy("sess-owned".to_string())
        );
        for bad in ["", "   ", "../escape", "a/b", "bad\\id", "bad\nid"] {
            assert_eq!(
                book.resolve_by_session_id(bad, |_| false).unwrap_err(),
                SessionAttachError::InvalidSessionId(bad.to_string()),
                "unexpected result for {bad:?}"
            );
        }
    }

    #[test]
    fn read_archive_handles_missing_db_roundtrip_and_corrupt_gzip() {
        let missing_dir = tempdir().expect("missing tempdir");
        assert!(read_archive(missing_dir.path()).is_empty());

        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-arch-1", 1, 100));
        let archived = book.archive("sess-arch-1").expect("archive ok");
        assert_eq!(archived.session_id, "sess-arch-1");
        let items = read_archive(tmp.path());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].session_id, "sess-arch-1");

        // Invalid JSON inside valid gzip is skipped without dropping valid rows.
        let db = StateDb::open(tmp.path()).expect("open state.db");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut encoder, b"{not json").expect("write bad json");
        let bad_json_gz = encoder.finish().expect("finish bad json gz");
        db.with_tx_io(|tx| {
            tx.execute(
                "INSERT INTO session_archives (session_id, record_gzip) VALUES (?1, ?2)",
                params!["bad-json", bad_json_gz],
            )
            .map_err(sqlite_io)?;
            Ok(())
        })
        .expect("insert bad json gzip");
        let after_bad_json = read_archive(tmp.path());
        assert_eq!(after_bad_json.len(), 1);
        assert_eq!(after_bad_json[0].session_id, "sess-arch-1");

        // Corrupt gzip bytes cause read_archive to fail closed to empty without panicking.
        db.with_tx_io(|tx| {
            tx.execute(
                "INSERT INTO session_archives (session_id, record_gzip) VALUES (?1, ?2)",
                params!["bad-gz", b"not-valid-gzip".as_slice()],
            )
            .map_err(sqlite_io)?;
            Ok(())
        })
        .expect("insert corrupt gzip");
        assert!(read_archive(tmp.path()).is_empty());
    }

    #[test]
    fn latest_session_seq_and_bind_scope_handle_sqlite_errors_atomically() {
        let empty_dir = tempdir().expect("empty tempdir");
        let empty_book = BranchBook::new(empty_dir.path());
        assert_eq!(empty_book.latest_session_seq("   "), 0);
        assert_eq!(empty_book.latest_session_seq("sess-a"), 0);

        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-a", 1, 100));
        book.put(branch("sess-b", 1, 200));
        book.bind_client_scope_to_session("scope-old", "sess-a")
            .expect("seed scope-old");

        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_graft_insert
                 BEFORE INSERT ON session_scope_grafts
                 BEGIN
                     SELECT RAISE(ABORT, 'inject graft insert failure');
                 END;",
            )
        })
        .expect("install graft insert trigger");

        let ins_err = book
            .bind_client_scope_to_session("scope-new", "sess-b")
            .expect_err("insert trigger must return Err");
        assert!(
            ins_err.to_string().contains("inject graft insert failure"),
            "err={ins_err}"
        );
        assert!(book.grafted_session_for_scope("scope-new").is_none());

        db.with_conn(|conn| {
            conn.execute_batch(
                "DROP TRIGGER fail_graft_insert;
                 CREATE TRIGGER fail_graft_update
                 BEFORE UPDATE ON session_scope_grafts
                 BEGIN
                     SELECT RAISE(ABORT, 'inject graft update failure');
                 END;",
            )
        })
        .expect("install graft update trigger");

        let upd_err = book
            .bind_client_scope_to_session("scope-old", "sess-b")
            .expect_err("update trigger must return Err");
        assert!(
            upd_err.to_string().contains("inject graft update failure"),
            "err={upd_err}"
        );
        assert_eq!(
            book.grafted_session_for_scope("scope-old")
                .map(|b| b.session_id),
            Some("sess-a".to_string())
        );

        let reopened = BranchBook::new(tmp.path());
        assert!(reopened.grafted_session_for_scope("scope-new").is_none());
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-old")
                .map(|b| b.session_id),
            Some("sess-a".to_string())
        );

        db.with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_graft_update;"))
            .expect("drop graft update trigger");
        assert_eq!(
            book.bind_client_scope_to_session("scope-old", "sess-b")
                .expect("retry rebind"),
            "sess-b"
        );
        assert_eq!(
            BranchBook::new(tmp.path())
                .grafted_session_for_scope("scope-old")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );

        // Corrupt schema for session_watermarks forces latest_session_seq read error -> 0.
        let bad_dir = tempdir().expect("bad schema tempdir");
        let bad_db = StateDb::open(bad_dir.path()).expect("open bad schema db");
        bad_db
            .with_conn(|conn| {
                conn.execute_batch(
                    "DROP TABLE session_watermarks;
                     CREATE TABLE session_watermarks (wrong_col TEXT);",
                )
            })
            .expect("break session_watermarks schema");
        let bad_book = BranchBook::new(bad_dir.path());
        assert_eq!(bad_book.latest_session_seq("sess-a"), 0);
        // Same broken schema forces session_has_event_state_conn to error; bind must fail closed.
        assert_eq!(
            bad_book.bind_client_scope_to_session("   ", "sess-missing"),
            Err(SessionSelectorError::NotFound("sess-missing".to_string()))
        );
    }

    #[test]
    fn drop_session_cleans_plane_bindings_handles_padding_empty_db_and_preserves_other_grafts() {
        let missing_dir = tempdir().expect("missing db tempdir");
        let missing_book = BranchBook::new(missing_dir.path());
        assert!(missing_book.drop_session("sess-missing").is_none());
        assert!(!state_db_path(missing_dir.path()).exists());

        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-a", 1, 100));
        book.put(branch("sess-b", 1, 200));
        book.put(branch("sess-pad", 1, 300));
        book.set_plane_binding("sess-a", Some("fp-a"), &[])
            .expect("bind plane a");
        book.set_plane_binding("sess-b", Some("fp-b"), &[])
            .expect("bind plane b");
        book.set_plane_binding("sess-pad", Some("fp-pad"), &[])
            .expect("bind plane pad");
        book.set_plane_binding("sess-orphan-plane", Some("fp-orphan"), &[])
            .expect("bind orphan plane");
        book.set_session_workspace("sess-pad", "/work/pad");
        book.record_transcript("sess-pad", &[serde_json::json!({"role": "user"})]);
        book.bind_client_scope_to_session("scope-a", "sess-a")
            .expect("graft a");
        book.bind_client_scope_to_session("scope-b", "sess-b")
            .expect("graft b");
        book.bind_client_scope_to_session("scope-pad", "sess-pad")
            .expect("graft pad");

        // Seed empty-id plane binding and transcript rows to verify blank drop_session("") / "   " does not touch them.
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_tx_io(|tx| {
            tx.execute(
                "INSERT INTO session_plane_bindings (session_id, client_session_fp, binding_json)
                 VALUES ('', NULL, '{}')",
                [],
            )
            .map_err(sqlite_io)?;
            tx.execute(
                "INSERT INTO session_transcripts (session_id, messages_json, updated_at)
                 VALUES ('', '[]', 0)",
                [],
            )
            .map_err(sqlite_io)?;
            Ok(())
        })
        .expect("seed empty-id plane and transcript rows");

        let dropped_a = book.drop_session("sess-a").expect("drop sess-a");
        assert_eq!(dropped_a.session_id, "sess-a");
        assert!(book.plane_binding("sess-a").is_none());
        assert!(book.plane_binding_for_client("fp-a").is_none());
        assert!(book.grafted_session_for_scope("scope-a").is_none());
        assert!(book.plane_binding("sess-b").is_some());
        assert_eq!(
            book.grafted_session_for_scope("scope-b")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );

        // Orphan plane binding (no branch) is removed from both memory and SQLite.
        assert!(book.drop_session("sess-orphan-plane").is_none());
        assert!(book.plane_binding("sess-orphan-plane").is_none());
        assert!(book.plane_binding_for_client("fp-orphan").is_none());

        // Padded id clears trimmed side-tables (including plane_bindings) without dropping exact branch.
        assert!(book.drop_session(" sess-pad ").is_none());
        assert!(book.plane_binding("sess-pad").is_none());
        assert!(book.session_workspace("sess-pad").is_none());
        assert!(book.session_transcript("sess-pad").is_empty());
        assert!(book.grafted_session_for_scope("scope-pad").is_none());

        // Whitespace-only id must not delete empty-id or valid rows.
        assert!(book.drop_session("   ").is_none());
        let counts: (i64, i64, i64, i64) = db
            .with_conn(|conn| {
                let a = conn.query_row(
                    "SELECT COUNT(*) FROM session_plane_bindings WHERE session_id = 'sess-a'",
                    [],
                    |r| r.get(0),
                )?;
                let b = conn.query_row(
                    "SELECT COUNT(*) FROM session_plane_bindings WHERE session_id = 'sess-b'",
                    [],
                    |r| r.get(0),
                )?;
                let pad = conn.query_row(
                    "SELECT COUNT(*) FROM session_plane_bindings WHERE session_id = 'sess-pad'",
                    [],
                    |r| r.get(0),
                )?;
                let empty = conn.query_row(
                    "SELECT COUNT(*) FROM session_plane_bindings WHERE session_id = ''",
                    [],
                    |r| r.get(0),
                )?;
                Ok((a, b, pad, empty))
            })
            .expect("count plane rows");
        assert_eq!(counts, (0, 1, 0, 1));
        let transcript_counts: (i64, i64) = db
            .with_conn(|conn| {
                let pad = conn.query_row(
                    "SELECT COUNT(*) FROM session_transcripts WHERE session_id = 'sess-pad'",
                    [],
                    |r| r.get(0),
                )?;
                let empty = conn.query_row(
                    "SELECT COUNT(*) FROM session_transcripts WHERE session_id = ''",
                    [],
                    |r| r.get(0),
                )?;
                Ok((pad, empty))
            })
            .expect("count transcript rows");
        assert_eq!(transcript_counts, (0, 1));

        // Failure deleting from session_plane_bindings aborts drop_session and keeps memory intact.
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_plane_delete
                 BEFORE DELETE ON session_plane_bindings
                 BEGIN
                     SELECT RAISE(ABORT, 'inject plane delete failure');
                 END;",
            )
        })
        .expect("install plane delete trigger");
        assert!(book.drop_session("sess-b").is_none());
        assert!(book.plane_binding("sess-b").is_some());
        assert_eq!(
            book.grafted_session_for_scope("scope-b")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );
        db.with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_plane_delete;"))
            .expect("drop plane delete trigger");

        let reopened = BranchBook::new(tmp.path());
        assert!(reopened.plane_binding("sess-a").is_none());
        assert!(reopened.plane_binding("sess-orphan-plane").is_none());
        assert!(reopened.plane_binding("sess-pad").is_none());
        assert!(reopened.session_transcript("sess-pad").is_empty());
        assert!(reopened.plane_binding("sess-b").is_some());
        assert_eq!(
            reopened
                .grafted_session_for_scope("scope-b")
                .map(|b| b.session_id),
            Some("sess-b".to_string())
        );
    }

    #[test]
    fn session_id_for_client_and_latest_client_fp_for_session_pick_newest() {
        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_tx_io(|tx| {
            let mut old_a = branch("sess-a", 1, 100);
            old_a.client_session_fp = Some("fp-shared".to_string());
            let mut new_b = branch("sess-b", 1, 200);
            new_b.client_session_fp = Some("fp-shared".to_string());
            let mut tie_c = branch("sess-c", 1, 200);
            tie_c.client_session_fp = Some("fp-shared".to_string());

            let mut fp_old = branch("sess-multi", 1, 100);
            fp_old.client_session_fp = Some("fp-1".to_string());
            let mut fp_tie_a = branch("sess-multi", 1, 200);
            fp_tie_a.client_session_fp = Some("fp-2".to_string());
            let mut fp_tie_b = branch("sess-multi", 1, 200);
            fp_tie_b.client_session_fp = Some("fp-3".to_string());
            let mut fp_empty = branch("sess-multi", 1, 300);
            fp_empty.client_session_fp = Some(String::new());

            for rec in [old_a, new_b, tie_c, fp_old, fp_tie_a, fp_tie_b, fp_empty] {
                insert_branch_tx(tx, &rec)?;
            }
            Ok(())
        })
        .expect("seed branch rows");

        let book = BranchBook::new(tmp.path());
        assert_eq!(book.session_id_for_client("   "), None);
        assert_eq!(book.session_id_for_client("fp-missing"), None);
        assert_eq!(
            book.session_id_for_client(" fp-shared "),
            Some("sess-c".to_string())
        );

        assert_eq!(book.latest_client_fp_for_session("sess-missing"), None);
        assert_eq!(
            book.latest_client_fp_for_session("sess-multi"),
            Some("fp-3".to_string())
        );
        let bound = book
            .set_plane_binding("sess-multi", None, &[])
            .expect("inherit latest client fp");
        assert_eq!(bound.client_session_fp.as_deref(), Some("fp-3"));
    }

    #[test]
    fn clear_kept_clears_only_branch_and_persists() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let mut only = branch("sess-only-kept", 1, 100);
        only.kept = Some(true);
        book.put(only);

        book.clear_kept("sess-only-kept");
        assert_eq!(
            book.resolve_session_selector("sess-only-kept")
                .expect("resolve cleared branch")
                .kept,
            None
        );
        let reopened = BranchBook::new(tmp.path());
        assert_eq!(
            reopened
                .resolve_session_selector("sess-only-kept")
                .expect("resolve reopened branch")
                .kept,
            None
        );
    }

    #[test]
    fn drop_session_returns_none_when_branches_lock_is_poisoned() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = book.branches.lock().expect("lock branches");
            panic!("poison branches mutex");
        }));
        assert!(book.branches.is_poisoned());
        assert!(book.drop_session("sess-any").is_none());
    }

    #[test]
    fn single_session_branch_and_plane_updates_preserve_other_session_rowids() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let mut sess_b = branch("sess-b", 1, 200);
        sess_b.kept = Some(true);
        book.put(branch("sess-a", 1, 100));
        book.put(sess_b);
        book.put(branch("sess-c", 1, 300));
        book.set_plane_binding("sess-a", Some("fp-a"), &[])
            .expect("bind plane a");
        book.set_plane_binding("sess-b", Some("fp-b"), &[])
            .expect("bind plane b");
        book.set_plane_binding("sess-c", Some("fp-c"), &[])
            .expect("bind plane c");

        let db = StateDb::open(tmp.path()).expect("open state.db");
        let read_ords = |table: &str| -> BTreeMap<String, i64> {
            db.with_conn(|conn| {
                let mut stmt = conn.prepare(&format!(
                    "SELECT session_id, ord FROM {table} ORDER BY ord ASC"
                ))?;
                let rows = stmt.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?;
                let mut out = BTreeMap::new();
                for row in rows {
                    let (sid, ord) = row?;
                    out.insert(sid, ord);
                }
                Ok(out)
            })
            .expect("read rowids")
        };

        let branch_ords_before = read_ords("session_branches");
        let plane_ords_before = read_ords("session_plane_bindings");

        let mut sess_b_v2 = branch("sess-b", 2, 500);
        sess_b_v2.kept = Some(true);
        book.put(sess_b_v2);
        let branch_ords_after_put = read_ords("session_branches");
        assert_eq!(
            branch_ords_after_put["sess-a"],
            branch_ords_before["sess-a"]
        );
        assert_eq!(
            branch_ords_after_put["sess-c"],
            branch_ords_before["sess-c"]
        );
        assert_eq!(
            book.resolve_session_selector("sess-b")
                .expect("sess-b updated")
                .items,
            2
        );

        book.clear_kept("sess-b");
        let branch_ords_after_clear = read_ords("session_branches");
        assert_eq!(
            branch_ords_after_clear["sess-a"],
            branch_ords_before["sess-a"]
        );
        assert_eq!(
            branch_ords_after_clear["sess-c"],
            branch_ords_before["sess-c"]
        );
        assert_eq!(
            book.resolve_session_selector("sess-b")
                .expect("sess-b cleared")
                .kept,
            None
        );

        book.set_plane_binding("sess-b", Some("fp-b-2"), &[])
            .expect("update plane b");
        let plane_ords_after_upd = read_ords("session_plane_bindings");
        assert_eq!(plane_ords_after_upd["sess-a"], plane_ords_before["sess-a"]);
        assert_eq!(plane_ords_after_upd["sess-c"], plane_ords_before["sess-c"]);
        assert_eq!(
            book.plane_binding("sess-b")
                .and_then(|b| b.client_session_fp),
            Some("fp-b-2".to_string())
        );

        assert!(book.drop_session("sess-b").is_some());
        let branch_ords_after_drop = read_ords("session_branches");
        let plane_ords_after_drop = read_ords("session_plane_bindings");
        assert_eq!(
            branch_ords_after_drop["sess-a"],
            branch_ords_before["sess-a"]
        );
        assert_eq!(
            branch_ords_after_drop["sess-c"],
            branch_ords_before["sess-c"]
        );
        assert!(!branch_ords_after_drop.contains_key("sess-b"));
        assert_eq!(plane_ords_after_drop["sess-a"], plane_ords_before["sess-a"]);
        assert_eq!(plane_ords_after_drop["sess-c"], plane_ords_before["sess-c"]);
        assert!(!plane_ords_after_drop.contains_key("sess-b"));

        let reopened = BranchBook::new(tmp.path());
        assert_eq!(reopened.size(), 2);
        assert_eq!(
            reopened
                .resolve_session_selector("sess-a")
                .expect("reopened sess-a")
                .at,
            100
        );
        assert_eq!(
            reopened
                .resolve_session_selector("sess-c")
                .expect("reopened sess-c")
                .at,
            300
        );
    }

    #[test]
    fn targeted_upsert_trigger_failure_keeps_memory_and_sqlite_clean() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let mut sess_a = branch("sess-a", 1, 100);
        sess_a.kept = Some(true);
        book.put(sess_a);
        book.put(branch("sess-other", 1, 200));
        book.set_plane_binding("sess-a", Some("fp-a-orig"), &[])
            .expect("seed plane a");

        let db = StateDb::open(tmp.path()).expect("open state.db");
        let (branch_ord_before, plane_ord_before): (i64, i64) = db
            .with_conn(|conn| {
                let b_ord = conn.query_row(
                    "SELECT ord FROM session_branches WHERE session_id = 'sess-a'",
                    [],
                    |r| r.get(0),
                )?;
                let p_ord = conn.query_row(
                    "SELECT ord FROM session_plane_bindings WHERE session_id = 'sess-a'",
                    [],
                    |r| r.get(0),
                )?;
                Ok((b_ord, p_ord))
            })
            .expect("read initial ords");

        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_branch_ins_a
                 BEFORE INSERT ON session_branches
                 WHEN NEW.session_id = 'sess-a'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected branch upsert failure');
                 END;
                 CREATE TRIGGER fail_plane_ins_a
                 BEFORE INSERT ON session_plane_bindings
                 WHEN NEW.session_id = 'sess-a'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected plane upsert failure');
                 END;",
            )
        })
        .expect("install triggers");

        book.put(branch("sess-a", 9, 999));
        let after_put = book
            .resolve_session_selector("sess-a")
            .expect("sess-a preserved after put failure");
        assert_eq!(after_put.items, 1);
        assert_eq!(after_put.at, 100);
        assert_eq!(after_put.kept, Some(true));

        book.clear_kept("sess-a");
        let after_clear = book
            .resolve_session_selector("sess-a")
            .expect("sess-a preserved after clear_kept failure");
        assert_eq!(after_clear.kept, Some(true));

        assert!(
            book.set_plane_binding("sess-a", Some("fp-a-new"), &[])
                .is_err()
        );
        assert_eq!(
            book.plane_binding("sess-a")
                .and_then(|b| b.client_session_fp),
            Some("fp-a-orig".to_string())
        );

        let (branch_ord_after, plane_ord_after): (i64, i64) = db
            .with_conn(|conn| {
                let b_ord = conn.query_row(
                    "SELECT ord FROM session_branches WHERE session_id = 'sess-a'",
                    [],
                    |r| r.get(0),
                )?;
                let p_ord = conn.query_row(
                    "SELECT ord FROM session_plane_bindings WHERE session_id = 'sess-a'",
                    [],
                    |r| r.get(0),
                )?;
                Ok((b_ord, p_ord))
            })
            .expect("read rolled-back ords");
        assert_eq!(branch_ord_after, branch_ord_before);
        assert_eq!(plane_ord_after, plane_ord_before);

        db.with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER fail_branch_ins_a; DROP TRIGGER fail_plane_ins_a;")
        })
        .expect("drop triggers");

        let reopened = BranchBook::new(tmp.path());
        let persisted = reopened
            .resolve_session_selector("sess-a")
            .expect("reopened sess-a");
        assert_eq!(persisted.items, 1);
        assert_eq!(persisted.at, 100);
        assert_eq!(persisted.kept, Some(true));
        assert_eq!(
            reopened
                .plane_binding("sess-a")
                .and_then(|b| b.client_session_fp),
            Some("fp-a-orig".to_string())
        );
    }

    #[test]
    fn sync_session_events_tail_handles_empty_short_exact_overflow_clamp_and_pruned_streams() {
        let missing_dir = tempdir().expect("missing db tempdir");
        let missing_book = BranchBook::new(missing_dir.path());
        assert_eq!(
            missing_book
                .sync_session_events_tail("missing", 10)
                .unwrap_err(),
            SessionSelectorError::NotFound("missing".to_string())
        );
        assert_eq!(
            missing_book
                .sync_session_events_tail("../bad", 10)
                .unwrap_err(),
            SessionSelectorError::InvalidSelector("../bad".to_string())
        );

        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-tail-empty", 1, 100));
        book.put(branch("sess-tail-short", 1, 200));
        book.put(branch("sess-tail-exact", 1, 300));
        book.put(branch("sess-tail-long", 1, 400));
        book.put(branch("sess-tail-pruned", 1, 500));
        book.put(branch("sess-tail-wm", 1, 600));

        assert!(matches!(
            book.sync_session_events_tail("sess-tail-", 10),
            Err(SessionSelectorError::AmbiguousPrefix { .. })
        ));

        let empty = book
            .sync_session_events_tail("sess-tail-empty", 10)
            .expect("empty tail");
        assert_eq!(empty.session_id, "sess-tail-empty");
        assert_eq!(empty.since_seq, 0);
        assert_eq!(empty.earliest_seq, 0);
        assert_eq!(empty.latest_seq, 0);
        assert_eq!(empty.next_since_seq, 0);
        assert!(!empty.has_more);
        assert!(!empty.truncated);
        assert!(empty.events.is_empty());

        for i in 1..=5 {
            append_turn(
                &book,
                "sess-tail-short",
                SessionEventKind::UserTurn,
                &format!("short-{i}"),
            );
        }
        let short = book
            .sync_session_events_tail("sess-tail-short", 10)
            .expect("short tail");
        assert_eq!(
            short.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
        assert_eq!(short.since_seq, 0);
        assert_eq!(short.earliest_seq, 1);
        assert_eq!(short.latest_seq, 5);
        assert_eq!(short.next_since_seq, short.latest_seq);
        assert!(!short.has_more);
        assert!(!short.truncated);

        for i in 1..=10 {
            append_turn(
                &book,
                "sess-tail-exact",
                SessionEventKind::UserTurn,
                &format!("exact-{i}"),
            );
        }
        let exact = book
            .sync_session_events_tail("sess-tail-exact", 10)
            .expect("exact tail");
        assert_eq!(
            exact.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            (1..=10).collect::<Vec<_>>()
        );
        assert_eq!(exact.since_seq, 0);
        assert_eq!(exact.earliest_seq, 1);
        assert_eq!(exact.latest_seq, 10);
        assert_eq!(exact.next_since_seq, exact.latest_seq);
        assert!(!exact.has_more);
        assert!(!exact.truncated);

        for i in 1..=50 {
            append_turn(
                &book,
                "sess-tail-long",
                SessionEventKind::AssistantTurn,
                &format!("long-{i}"),
            );
        }
        let overflow = book
            .sync_session_events_tail("sess-tail-long", 10)
            .expect("overflow tail");
        assert_eq!(
            overflow.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            (41..=50).collect::<Vec<_>>()
        );
        assert_eq!(
            overflow.events.first().map(|e| e.summary.as_str()),
            Some("long-41")
        );
        assert_eq!(
            overflow.events.last().map(|e| e.summary.as_str()),
            Some("long-50")
        );
        assert_eq!(overflow.since_seq, 40);
        assert_eq!(overflow.earliest_seq, 1);
        assert_eq!(overflow.latest_seq, 50);
        assert_eq!(overflow.next_since_seq, overflow.latest_seq);
        assert!(!overflow.has_more);
        assert!(overflow.truncated);

        let clamped = book
            .sync_session_events_tail("sess-tail-long", 0)
            .expect("limit 0 clamps to 1");
        assert_eq!(
            clamped.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![50]
        );
        assert_eq!(clamped.since_seq, 49);
        assert_eq!(clamped.next_since_seq, 50);
        assert!(!clamped.has_more);
        assert!(clamped.truncated);

        for i in 1..=14 {
            append_turn(
                &book,
                "sess-tail-pruned",
                SessionEventKind::UserTurn,
                &format!("pruned-{i}"),
            );
        }
        let db = StateDb::open(tmp.path()).expect("open state.db");
        db.with_tx_io(|tx| {
            tx.execute(
                "DELETE FROM session_events WHERE session_id = 'sess-tail-pruned' AND seq < 10",
                [],
            )
            .map_err(sqlite_io)?;
            upsert_watermark_tx(tx, "sess-tail-wm", 7)?;
            Ok(())
        })
        .expect("seed pruned and watermark-only streams");

        let pruned = book
            .sync_session_events_tail("sess-tail-pruned", 10)
            .expect("pruned tail");
        assert_eq!(
            pruned.events.iter().map(|e| e.seq).collect::<Vec<_>>(),
            (10..=14).collect::<Vec<_>>()
        );
        assert_eq!(pruned.since_seq, 0);
        assert_eq!(pruned.earliest_seq, 10);
        assert_eq!(pruned.latest_seq, 14);
        assert_eq!(pruned.next_since_seq, 14);
        assert!(!pruned.has_more);
        assert!(pruned.truncated);

        let wm_only = book
            .sync_session_events_tail("sess-tail-wm", 10)
            .expect("watermark-only tail");
        assert!(wm_only.events.is_empty());
        assert_eq!(wm_only.since_seq, 0);
        assert_eq!(wm_only.earliest_seq, 0);
        assert_eq!(wm_only.latest_seq, 7);
        assert_eq!(wm_only.next_since_seq, 7);
        assert!(!wm_only.has_more);
        assert!(wm_only.truncated);
    }

    #[test]
    fn commit_session_turn_commits_atomically_and_rolls_back_all_tables_on_failure() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.put(branch("sess-other", 1, 50));

        let db = StateDb::open(tmp.path()).expect("open state.db");
        let other_ord_before: i64 = db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT ord FROM session_branches WHERE session_id = 'sess-other'",
                    [],
                    |r| r.get(0),
                )
            })
            .expect("read sess-other ord");

        let empty_err = book
            .commit_session_turn("   ", SessionTurnCommit::default())
            .expect_err("blank session_id rejected");
        assert_eq!(empty_err.kind(), io::ErrorKind::InvalidInput);

        let mismatch_err = book
            .commit_session_turn(
                "sess-turn",
                SessionTurnCommit {
                    branch: Some(branch("sess-mismatch", 1, 10)),
                    ..SessionTurnCommit::default()
                },
            )
            .expect_err("mismatched branch session_id rejected");
        assert_eq!(mismatch_err.kind(), io::ErrorKind::InvalidInput);

        assert_eq!(
            book.commit_session_turn("sess-turn", SessionTurnCommit::default())
                .expect("empty commit is no-op"),
            None
        );

        let first_seq = book
            .commit_session_turn(
                "sess-turn",
                SessionTurnCommit {
                    branch: Some(branch("sess-turn", 1, 100)),
                    parent_session_id: Some("sess-other".to_string()),
                    transcript: Some(vec![serde_json::json!({"role": "user", "content": "hi"})]),
                    workspace: Some("/work/turn-1".to_string()),
                    event: Some(PendingSessionEvent {
                        kind: SessionEventKind::AssistantTurn,
                        plane_id: Some("plane-a".to_string()),
                        tool_name: None,
                        is_error: None,
                        subagent_session_id: None,
                        summary: "turn-1 reply".to_string(),
                        payload: Some(serde_json::json!({"rounds": 1})),
                    }),
                },
            )
            .expect("atomic first commit");
        assert_eq!(first_seq, Some(1));

        let other_ord_after: i64 = db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT ord FROM session_branches WHERE session_id = 'sess-other'",
                    [],
                    |r| r.get(0),
                )
            })
            .expect("read sess-other ord after commit");
        assert_eq!(other_ord_after, other_ord_before);

        assert_eq!(
            book.commit_session_turn(
                "sess-turn",
                SessionTurnCommit {
                    branch: Some(branch("sess-turn", 2, 200)),
                    parent_session_id: None,
                    transcript: Some(vec![
                        serde_json::json!({"role": "user", "content": "hi"}),
                        serde_json::json!({"role": "assistant", "content": "hello"}),
                    ]),
                    workspace: Some("/work/turn-1".to_string()),
                    event: None,
                },
            )
            .expect("commit without event"),
            None
        );

        // Failing event append must roll back branch, transcript, and workspace in both SQLite and memory.
        install_events_abort_trigger(tmp.path());
        let fail_res = book.commit_session_turn(
            "sess-turn",
            SessionTurnCommit {
                branch: Some(branch("sess-turn", 9, 999)),
                parent_session_id: None,
                transcript: Some(vec![
                    serde_json::json!({"role": "user", "content": "dirty"}),
                ]),
                workspace: Some("/work/dirty".to_string()),
                event: Some(PendingSessionEvent {
                    kind: SessionEventKind::AssistantTurn,
                    plane_id: None,
                    tool_name: None,
                    is_error: None,
                    subagent_session_id: None,
                    summary: "must roll back".to_string(),
                    payload: None,
                }),
            },
        );
        assert!(fail_res.is_err());
        drop_events_abort_trigger(tmp.path());

        assert_eq!(
            book.resolve_session_selector("sess-turn")
                .expect("mem branch unchanged")
                .items,
            2
        );
        assert_eq!(
            book.session_workspace("sess-turn").as_deref(),
            Some("/work/turn-1")
        );
        assert_eq!(book.session_transcript("sess-turn").len(), 2);
        assert_eq!(book.latest_session_seq("sess-turn"), 1);

        let reopened = BranchBook::new(tmp.path());
        let persisted_branch = reopened
            .resolve_session_selector("sess-turn")
            .expect("reopened branch");
        assert_eq!(persisted_branch.items, 2);
        assert_eq!(persisted_branch.at, 200);
        // Subagent parent marker stayed sticky across plain update and failed commit.
        assert_eq!(
            reopened
                .resolve_session_selector("latest")
                .expect("latest excludes subagent")
                .session_id,
            "sess-other"
        );
        assert_eq!(
            reopened.session_workspace("sess-turn").as_deref(),
            Some("/work/turn-1")
        );
        assert_eq!(reopened.session_transcript("sess-turn").len(), 2);
        let tail = reopened
            .sync_session_events_tail("sess-turn", 10)
            .expect("tail after commit");
        assert_eq!(tail.events.len(), 1);
        assert_eq!(tail.events[0].seq, 1);
        assert_eq!(tail.events[0].summary, "turn-1 reply");
        assert_eq!(tail.next_since_seq, 1);
        assert!(!tail.has_more);
        assert!(!tail.truncated);
        assert_no_legacy_files(tmp.path());
    }

    #[test]
    fn sync_session_events_tail_returns_empty_batch_without_state_db() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        book.branches
            .lock()
            .expect("lock branches")
            .push(StoredBranch {
                record: branch("sess-no-db", 1, 100),
                parent_session_id: None,
            });
        assert!(!state_db_path(tmp.path()).is_file());

        let batch = book
            .sync_session_events_tail("sess-no-db", 10)
            .expect("tail without state.db");
        assert_eq!(batch.session_id, "sess-no-db");
        assert_eq!(batch.since_seq, 0);
        assert_eq!(batch.latest_seq, 0);
        assert_eq!(batch.earliest_seq, 0);
        assert_eq!(batch.next_since_seq, 0);
        assert!(!batch.has_more);
        assert!(!batch.truncated);
        assert!(batch.events.is_empty());
    }

    #[test]
    fn commit_session_turn_persists_branch_only_commit() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let seq = book
            .commit_session_turn(
                "sess-branch-only",
                SessionTurnCommit {
                    branch: Some(branch("sess-branch-only", 3, 300)),
                    ..SessionTurnCommit::default()
                },
            )
            .expect("branch-only commit");
        assert_eq!(seq, None);

        let live = book
            .resolve_session_selector("sess-branch-only")
            .expect("in-memory branch");
        assert_eq!(live.items, 3);
        assert_eq!(live.at, 300);

        let reopened = BranchBook::new(tmp.path());
        let persisted = reopened
            .resolve_session_selector("sess-branch-only")
            .expect("persisted branch");
        assert_eq!(persisted.items, 3);
        assert_eq!(persisted.at, 300);
    }

    #[test]
    fn commit_session_turn_reports_poisoned_lock_messages() {
        let tmp_b = tempdir().expect("tempdir branches");
        let book_b = BranchBook::new(tmp_b.path());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = book_b.branches.lock().expect("lock branches");
            panic!("poison branches mutex");
        }));
        assert!(book_b.branches.is_poisoned());
        let err_b = book_b
            .commit_session_turn(
                "sess-poison-b",
                SessionTurnCommit {
                    branch: Some(branch("sess-poison-b", 1, 10)),
                    ..SessionTurnCommit::default()
                },
            )
            .expect_err("poisoned branches lock");
        assert_eq!(err_b.kind(), io::ErrorKind::Other);
        assert_eq!(err_b.to_string(), "branches lock poisoned");

        let tmp_w = tempdir().expect("tempdir workspaces");
        let book_w = BranchBook::new(tmp_w.path());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = book_w.workspaces.lock().expect("lock workspaces");
            panic!("poison workspaces mutex");
        }));
        assert!(book_w.workspaces.is_poisoned());
        let err_w = book_w
            .commit_session_turn(
                "sess-poison-w",
                SessionTurnCommit {
                    workspace: Some("/work/poison".to_string()),
                    ..SessionTurnCommit::default()
                },
            )
            .expect_err("poisoned workspaces lock");
        assert_eq!(err_w.kind(), io::ErrorKind::Other);
        assert_eq!(err_w.to_string(), "workspaces lock poisoned");

        let tmp_t = tempdir().expect("tempdir transcripts");
        let book_t = BranchBook::new(tmp_t.path());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = book_t.transcripts.lock().expect("lock transcripts");
            panic!("poison transcripts mutex");
        }));
        assert!(book_t.transcripts.is_poisoned());
        let err_t = book_t
            .commit_session_turn(
                "sess-poison-t",
                SessionTurnCommit {
                    transcript: Some(vec![serde_json::json!({"role": "user", "content": "x"})]),
                    ..SessionTurnCommit::default()
                },
            )
            .expect_err("poisoned transcripts lock");
        assert_eq!(err_t.kind(), io::ErrorKind::Other);
        assert_eq!(err_t.to_string(), "transcripts lock poisoned");
    }

    #[test]
    fn graft_token_format_and_uniqueness() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());

        let first = book.issue_graft_token("sess-fmt");
        let second = book.issue_graft_token("sess-fmt");

        for tok in [&first, &second] {
            assert!(tok.starts_with(GRAFT_TOKEN_PREFIX));
            assert_eq!(tok.len(), GRAFT_TOKEN_PREFIX.len() + GRAFT_TOKEN_HEX_LEN);
            let hex_part = &tok[GRAFT_TOKEN_PREFIX.len()..];
            assert_eq!(hex_part.len(), GRAFT_TOKEN_HEX_LEN);
            assert!(
                hex_part
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            );
        }
        assert_ne!(first, second);
    }

    #[test]
    fn graft_token_blank_session_id_is_rejected_without_polluting_table() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());

        assert_eq!(book.issue_graft_token(""), "");
        assert_eq!(book.issue_graft_token("   \t\n "), "");
        assert!(book.pending_graft_tokens.lock().expect("lock").is_empty());
    }

    #[test]
    fn graft_token_single_use_consume_trims_whitespace_and_blocks_replay() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());

        let tok = book.issue_graft_token("  sess-graft-ok  ");
        assert_eq!(
            book.consume_graft_token(&format!("  {tok}\n")),
            Some("sess-graft-ok".to_string())
        );
        assert_eq!(book.consume_graft_token(&tok), None);
        assert!(book.pending_graft_tokens.lock().expect("lock").is_empty());
    }

    #[test]
    fn graft_token_expiry_boundaries_and_pruning() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let t0 = 1_000_000;

        let tok_now = book.issue_graft_token_at("sess-now", t0);
        assert_eq!(
            book.consume_graft_token_at(&tok_now, t0),
            Some("sess-now".to_string())
        );

        let tok_last_valid = book.issue_graft_token_at("sess-last", t0);
        assert_eq!(
            book.consume_graft_token_at(&tok_last_valid, t0 + GRAFT_TOKEN_TTL_MS - 1),
            Some("sess-last".to_string())
        );

        let tok_exact = book.issue_graft_token_at("sess-exact", t0);
        assert_eq!(
            book.consume_graft_token_at(&tok_exact, t0 + GRAFT_TOKEN_TTL_MS),
            None
        );
        assert!(book.pending_graft_tokens.lock().expect("lock").is_empty());

        let tok_after = book.issue_graft_token_at("sess-after", t0);
        assert_eq!(
            book.consume_graft_token_at(&tok_after, t0 + GRAFT_TOKEN_TTL_MS + 1),
            None
        );
        assert!(book.pending_graft_tokens.lock().expect("lock").is_empty());

        let tok_clock_step_back = book.issue_graft_token_at("sess-step-back", t0);
        assert_eq!(
            book.consume_graft_token_at(&tok_clock_step_back, t0 - 1),
            Some("sess-step-back".to_string())
        );
        assert!(book.pending_graft_tokens.lock().expect("lock").is_empty());

        let tok_stale = book.issue_graft_token_at("sess-stale", t0);
        let tok_fresh = book.issue_graft_token_at("sess-fresh", t0 + GRAFT_TOKEN_TTL_MS);
        {
            let map = book.pending_graft_tokens.lock().expect("lock");
            assert_eq!(map.len(), 1);
            assert!(!map.contains_key(&tok_stale));
            assert!(map.contains_key(&tok_fresh));
        }
        assert_eq!(
            book.consume_graft_token_at(&tok_fresh, t0 + GRAFT_TOKEN_TTL_MS),
            Some("sess-fresh".to_string())
        );
    }

    #[test]
    fn graft_token_capacity_evicts_oldest_deterministically() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let same_ts = 5_000;
        let total = GRAFT_TOKEN_MAX_PENDING + 4;
        let mut issued = Vec::with_capacity(total);

        for i in 0..total {
            issued.push(book.issue_graft_token_at(&format!("s-{i}"), same_ts));
        }
        assert_eq!(
            book.pending_graft_tokens.lock().expect("lock").len(),
            GRAFT_TOKEN_MAX_PENDING
        );
        for tok in &issued[..4] {
            assert_eq!(book.consume_graft_token_at(tok, same_ts), None);
        }
        assert_eq!(
            book.consume_graft_token_at(&issued[4], same_ts),
            Some("s-4".to_string())
        );
        assert_eq!(
            book.consume_graft_token_at(&issued[total - 1], same_ts),
            Some(format!("s-{}", total - 1))
        );

        let tmp_ts = tempdir().expect("tempdir out-of-order");
        let book_ts = BranchBook::new(tmp_ts.path());
        let newer = book_ts.issue_graft_token_at("newer", 2_000);
        let older = book_ts.issue_graft_token_at("older", 1_000);
        for i in 0..(GRAFT_TOKEN_MAX_PENDING - 1) {
            book_ts.issue_graft_token_at(&format!("filler-{i}"), 3_000);
        }
        assert_eq!(
            book_ts.pending_graft_tokens.lock().expect("lock").len(),
            GRAFT_TOKEN_MAX_PENDING
        );
        assert_eq!(book_ts.consume_graft_token_at(&older, 3_000), None);
        assert_eq!(
            book_ts.consume_graft_token_at(&newer, 3_000),
            Some("newer".to_string())
        );
    }

    #[test]
    fn graft_token_rejects_invalid_prefix_and_unknown_without_disturbing_valid() {
        let tmp = tempdir().expect("tempdir");
        let book = BranchBook::new(tmp.path());
        let valid = book.issue_graft_token("sess-valid");

        assert_eq!(book.consume_graft_token(""), None);
        assert_eq!(book.consume_graft_token("   "), None);
        assert_eq!(
            book.consume_graft_token("wrong_0123456789abcdef01234567"),
            None
        );
        assert_eq!(
            book.consume_graft_token("mgraft_000000000000000000000000"),
            None
        );
        assert_eq!(
            book.consume_graft_token(&valid),
            Some("sess-valid".to_string())
        );
    }
}
