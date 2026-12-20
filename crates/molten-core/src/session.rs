use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::store::{now_ms, read_json, write_bytes_atomic_0600, write_json_atomic};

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
}

impl BranchBook {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let active_path = dir.join("sessions.json");
        let loaded = read_json::<SessionsFile>(&active_path)
            .map(|f| f.branches)
            .unwrap_or_default();
        Self {
            dir,
            active_path,
            branches: Mutex::new(loaded),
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

    fn persist_locked(&self, list: &[BranchRecord]) {
        let payload = SessionsFile {
            branches: list.to_vec(),
        };
        let _ = write_json_atomic(&self.active_path, &payload);
    }
}
