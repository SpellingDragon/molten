use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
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
    planes_path: PathBuf,
    plane_bindings: Mutex<Vec<PlaneBindingRecord>>,
    transcripts_path: PathBuf,
    transcripts: Mutex<BTreeMap<String, Vec<Value>>>,
}

impl BranchBook {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let active_path = dir.join("sessions.json");
        let loaded = read_json::<SessionsFile>(&active_path)
            .map(|f| f.branches)
            .unwrap_or_default();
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
        let pos = guard.iter().position(|b| b.session_id == session_id)?;
        let gone = guard.remove(pos);
        self.persist_locked(&guard);
        Some(gone)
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

    fn persist_locked(&self, list: &[BranchRecord]) {
        let payload = SessionsFile {
            branches: list.to_vec(),
        };
        let _ = write_json_atomic(&self.active_path, &payload);
    }

    fn persist_transcripts_locked(&self, transcripts: &BTreeMap<String, Vec<Value>>) {
        let payload = SessionTranscriptsFile {
            transcripts: transcripts.clone(),
        };
        let _ = write_json_atomic(&self.transcripts_path, &payload);
    }
}
