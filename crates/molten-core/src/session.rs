use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::planes::{ExecutionPlaneSpec, planes_fingerprint};
use crate::store::{now_ms, read_json, write_bytes_atomic_0600, write_json_atomic};

pub const MOLTEN_SESSION_HEADER: &str = "x-molten-session-id";
pub const SESSION_TRANSCRIPTS_FILE: &str = "session_transcripts.json";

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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SessionsFile {
    branches: Vec<BranchRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    workspaces: BTreeMap<String, String>,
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct BranchPlanesFile {
    #[serde(default)]
    bindings: Vec<PlaneBindingRecord>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SessionTranscriptsFile {
    #[serde(default)]
    transcripts: BTreeMap<String, Vec<Value>>,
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
    let archive_path = dir.join("sessions.archive.gz");
    let Ok(compressed) = fs::read(archive_path) else {
        return Vec::new();
    };
    let mut decoder = GzDecoder::new(&compressed[..]);
    let mut json_str = String::new();
    if decoder.read_to_string(&mut json_str).is_err() {
        return Vec::new();
    }
    serde_json::from_str(&json_str).unwrap_or_default()
}

fn write_archive(dir: &Path, items: &[BranchRecord]) {
    let archive_path = dir.join("sessions.archive.gz");
    let Ok(raw_json) = serde_json::to_vec(items) else {
        return;
    };
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    if encoder.write_all(&raw_json).is_err() {
        return;
    }
    let Ok(compressed) = encoder.finish() else {
        return;
    };
    let _ = write_bytes_atomic_0600(&archive_path, &compressed);
}

#[derive(Debug)]
pub struct BranchBook {
    dir: PathBuf,
    active_path: PathBuf,
    branches: Mutex<Vec<BranchRecord>>,
    workspaces: Mutex<BTreeMap<String, String>>,
    planes_path: PathBuf,
    plane_bindings: Mutex<Vec<PlaneBindingRecord>>,
    transcripts_path: PathBuf,
    transcripts: Mutex<BTreeMap<String, Vec<Value>>>,
}

impl BranchBook {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let active_path = dir.join("sessions.json");
        let loaded_file = read_json::<SessionsFile>(&active_path).unwrap_or_default();
        let loaded = loaded_file.branches;
        let loaded_workspaces = loaded_file.workspaces;
        let planes_path = dir.join("branch_planes.json");
        let loaded_planes = read_json::<BranchPlanesFile>(&planes_path)
            .map(|f| f.bindings)
            .unwrap_or_default();
        let transcripts_path = dir.join(SESSION_TRANSCRIPTS_FILE);
        let loaded_transcripts = read_json::<SessionTranscriptsFile>(&transcripts_path)
            .map(|f| f.transcripts)
            .unwrap_or_default();
        Self {
            dir,
            active_path,
            branches: Mutex::new(loaded),
            workspaces: Mutex::new(loaded_workspaces),
            planes_path,
            plane_bindings: Mutex::new(loaded_planes),
            transcripts_path,
            transcripts: Mutex::new(loaded_transcripts),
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

        for b in guard.iter() {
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
        let Some(found) = guard.iter().find(|b| b.session_id == sid) else {
            return Ok(None);
        };
        if is_busy(sid) {
            return Err(SessionAttachError::Busy(sid.to_string()));
        }
        Ok(Some(found.clone()))
    }

    pub fn resolve_session_selector(
        &self,
        selector: &str,
    ) -> Result<BranchRecord, SessionSelectorError> {
        let sel = selector.trim();
        if !is_valid_attach_session_id(sel) {
            return Err(SessionSelectorError::InvalidSelector(selector.to_string()));
        }
        let guard = self
            .branches
            .lock()
            .map_err(|_| SessionSelectorError::NotFound(sel.to_string()))?;
        if sel.eq_ignore_ascii_case("latest") {
            return guard
                .iter()
                .filter(|b| !b.session_id.trim().is_empty())
                .max_by(|a, b| {
                    a.at.cmp(&b.at)
                        .then_with(|| a.items.cmp(&b.items))
                        .then_with(|| a.session_id.cmp(&b.session_id))
                })
                .cloned()
                .ok_or_else(|| SessionSelectorError::NotFound("latest".to_string()));
        }
        if let Some(found) = guard
            .iter()
            .filter(|b| b.session_id == sel)
            .max_by(|a, b| a.at.cmp(&b.at).then_with(|| a.items.cmp(&b.items)))
        {
            return Ok(found.clone());
        }
        let mut matches: Vec<&str> = guard
            .iter()
            .filter(|b| b.session_id.starts_with(sel))
            .map(|b| b.session_id.as_str())
            .collect();
        matches.sort_unstable();
        matches.dedup();
        match matches.len() {
            0 => Err(SessionSelectorError::NotFound(sel.to_string())),
            1 => {
                let sid = matches[0];
                guard
                    .iter()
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

    pub fn set_session_workspace(&self, session_id: &str, workspace: &str) {
        let sid = session_id.trim();
        let ws = workspace.trim();
        if sid.is_empty() || ws.is_empty() {
            return;
        }
        let Ok(branch_guard) = self.branches.lock() else {
            return;
        };
        let Ok(mut ws_guard) = self.workspaces.lock() else {
            return;
        };
        if ws_guard.get(sid).map(String::as_str) == Some(ws) {
            return;
        }
        ws_guard.insert(sid.to_string(), ws.to_string());
        self.persist_sessions(&branch_guard, &ws_guard);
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
        let Ok(mut guard) = self.transcripts.lock() else {
            return;
        };
        guard.insert(sid.to_string(), messages.to_vec());
        self.persist_transcripts_locked(&guard);
    }

    pub fn append_transcript_messages(&self, session_id: &str, delta_messages: &[Value]) {
        let sid = session_id.trim();
        if sid.is_empty() || delta_messages.is_empty() {
            return;
        }
        let Ok(mut guard) = self.transcripts.lock() else {
            return;
        };
        guard
            .entry(sid.to_string())
            .or_default()
            .extend(delta_messages.iter().cloned());
        self.persist_transcripts_locked(&guard);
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
        if guard.remove(sid).is_none() {
            return false;
        }
        self.persist_transcripts_locked(&guard);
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

    pub fn put(&self, branch: BranchRecord) {
        let Ok(mut guard) = self.branches.lock() else {
            return;
        };
        if let Some(slot) = guard.iter_mut().find(|b| b.session_id == branch.session_id) {
            *slot = branch;
        } else {
            guard.push(branch);
        }
        self.persist_locked(&guard);
    }

    pub fn clear_kept(&self, session_id: &str) {
        let Ok(mut guard) = self.branches.lock() else {
            return;
        };
        if let Some(slot) = guard.iter_mut().find(|b| b.session_id == session_id) {
            slot.kept = None;
            self.persist_locked(&guard);
        }
    }

    pub fn drop_session(&self, session_id: &str) -> Option<BranchRecord> {
        self.clear_transcript(session_id);
        let Ok(mut guard) = self.branches.lock() else {
            return None;
        };
        let gone = guard
            .iter()
            .position(|b| b.session_id == session_id)
            .map(|pos| guard.remove(pos));
        let sid = session_id.trim();
        match self.workspaces.lock() {
            Ok(mut ws_guard) => {
                let mut ws_changed = ws_guard.remove(session_id).is_some();
                if sid != session_id {
                    ws_changed |= ws_guard.remove(sid).is_some();
                }
                if gone.is_some() || ws_changed {
                    self.persist_sessions(&guard, &ws_guard);
                }
            }
            Err(_) => {
                if gone.is_some() {
                    self.persist_locked(&guard);
                }
            }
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
        self.branches.lock().map(|g| g.clone()).unwrap_or_default()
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
        let mut next = guard.clone();
        match next.iter_mut().find(|b| b.session_id == record.session_id) {
            Some(slot) => *slot = record.clone(),
            None => next.push(record.clone()),
        }
        self.persist_planes_locked(&next)?;
        *guard = next;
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
        self.persist_planes_locked(&next)?;
        *guard = next;
        Ok(true)
    }

    fn latest_client_fp_for_session(&self, session_id: &str) -> Option<String> {
        let guard = self.branches.lock().ok()?;
        guard
            .iter()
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

    fn persist_planes_locked(&self, list: &[PlaneBindingRecord]) -> io::Result<()> {
        let payload = BranchPlanesFile {
            bindings: list.to_vec(),
        };
        write_json_atomic(&self.planes_path, &payload)
    }

    fn persist_sessions(&self, branches: &[BranchRecord], workspaces: &BTreeMap<String, String>) {
        let payload = SessionsFile {
            branches: branches.to_vec(),
            workspaces: workspaces.clone(),
        };
        let _ = write_json_atomic(&self.active_path, &payload);
    }

    fn persist_locked(&self, list: &[BranchRecord]) {
        let workspaces = self
            .workspaces
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        self.persist_sessions(list, &workspaces);
    }

    fn persist_transcripts_locked(&self, transcripts: &BTreeMap<String, Vec<Value>>) {
        let payload = SessionTranscriptsFile {
            transcripts: transcripts.clone(),
        };
        let _ = write_json_atomic(&self.transcripts_path, &payload);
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

    fn raw_sessions(dir: &std::path::Path) -> Value {
        let raw = fs::read_to_string(dir.join("sessions.json")).expect("sessions.json readable");
        serde_json::from_str(&raw).expect("sessions.json valid json")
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

        let dup = serde_json::json!({
            "branches": [
                serde_json::to_value(branch("dup-a-session", 1, 100)).expect("branch json"),
                serde_json::to_value(branch("dup-a-session", 5, 500)).expect("branch json"),
                serde_json::to_value(branch("dup-b-session", 2, 300)).expect("branch json"),
            ],
            "workspaces": { "dup-a-session": "/work/dup" }
        });
        let dup_dir = tempdir().expect("dup tempdir");
        fs::write(
            dup_dir.path().join("sessions.json"),
            serde_json::to_vec(&dup).expect("dup json"),
        )
        .expect("write sessions.json");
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
