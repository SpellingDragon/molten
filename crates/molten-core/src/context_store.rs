use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::UNIX_EPOCH;

use regex::Regex;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::history::ExtractedBlock;
use crate::session::BranchRecord;
use crate::spill::cap_json_string;
use crate::store::{STATE_DB_FILENAME, StateDb, now_ms, write_bytes_atomic_0600};
use crate::vault::SessionVaultStore;

const MAX_PAGE_BYTES: usize = 8192;
const MIN_LIMIT_BYTES: usize = 32;

static BLOCK_ID_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^[a-z0-9_-]+$").expect("valid block id regex"));

pub fn context_dir_for(dir: &Path, session_id: &str) -> Option<PathBuf> {
    if session_id.is_empty()
        || session_id.contains('/')
        || session_id.contains('\\')
        || session_id.contains('\0')
        || session_id == "."
        || session_id == ".."
    {
        return None;
    }
    let base = Path::new(session_id).file_name()?.to_str()?;
    if base != session_id {
        return None;
    }
    Some(dir.join("context").join(base))
}

pub fn kept_reply_path_for(dir: &Path, session_id: &str) -> Option<PathBuf> {
    context_dir_for(dir, session_id).map(|d| d.join("kept-reply.txt"))
}

pub fn utf8_safe_end(buf: &[u8], start: usize, end: usize) -> usize {
    let mut e = end.min(buf.len());
    if e >= buf.len() || e <= start {
        return e;
    }
    let mut back = 0;
    while e > start && back < 3 && (buf[e] & 0xc0) == 0x80 {
        e -= 1;
        back += 1;
    }
    e
}

#[derive(Debug, Clone)]
pub struct ContextReadOutcome {
    pub text: String,
    pub is_error: bool,
}

fn bounded_context_error(error_text: &str, block_id: &str, max_bytes: usize) -> ContextReadOutcome {
    let lower = error_text.to_ascii_lowercase();
    let fallback = if lower.contains("not found") || lower.contains("not_found") {
        r#"{"error":"not_found"}"#
    } else if lower.contains("offset") {
        r#"{"error":"invalid_offset"}"#
    } else {
        r#"{"error":"limit_too_small"}"#
    };
    if max_bytes < MIN_LIMIT_BYTES {
        return ContextReadOutcome {
            text: fallback.to_string(),
            is_error: true,
        };
    }
    if !block_id.is_empty() {
        let id_budget = 256.min(max_bytes.saturating_sub(48));
        if id_budget > 2 {
            let s = json!({
                "error": error_text,
                "block_id": cap_json_string(block_id, id_budget),
            })
            .to_string();
            if s.len() <= max_bytes {
                return ContextReadOutcome {
                    text: s,
                    is_error: true,
                };
            }
        }
    }
    let direct = json!({ "error": error_text }).to_string();
    if direct.len() <= max_bytes {
        return ContextReadOutcome {
            text: direct,
            is_error: true,
        };
    }
    ContextReadOutcome {
        text: fallback.to_string(),
        is_error: true,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ContextIndexEntry {
    block_id: String,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    bytes: usize,
    rid: String,
    #[serde(rename = "extractedAt")]
    extracted_at: i64,
    file_path: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ContextCleanupStats {
    pub removed: usize,
    pub orphans_removed: usize,
    pub evicted: usize,
    pub bytes: u64,
    pub kept: usize,
    pub kept_bytes: u64,
}

fn rollback_created_files(paths: &[PathBuf]) {
    for path in paths {
        if let Err(err) = fs::remove_file(path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                error = %err,
                path = %path.display(),
                "failed to roll back newly created context block file"
            );
        }
    }
}

fn scrub_for_context<'a>(
    text: &'a str,
    session_id: &str,
    tool_name: &str,
    vault: Option<&SessionVaultStore>,
    vault_scope_session_id: Option<&str>,
) -> Cow<'a, str> {
    let Some(store) = vault else {
        return Cow::Borrowed(text);
    };
    let effective_scope = vault_scope_session_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(session_id);
    Cow::Owned(store.scrub_inbound_text(effective_scope, tool_name, text))
}

#[derive(Debug)]
pub struct ContextStore {
    dir: PathBuf,
    orphan_ms: Option<u64>,
    max_dirs: Option<usize>,
    max_bytes: Option<u64>,
    lock: Mutex<(usize, u64)>,
}

impl ContextStore {
    pub fn new(
        dir: impl Into<PathBuf>,
        orphan_ms: Option<u64>,
        max_dirs: Option<usize>,
        max_bytes: Option<u64>,
    ) -> Self {
        Self {
            dir: dir.into(),
            orphan_ms,
            max_dirs,
            max_bytes,
            lock: Mutex::new((0, 0)),
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn open_db_if_exists(&self) -> Option<Arc<StateDb>> {
        if !self.dir.join(STATE_DB_FILENAME).is_file() {
            return None;
        }
        StateDb::open(&self.dir).ok()
    }

    fn delete_sessions_from_db(&self, session_ids: &[String]) {
        let Some(db) = self.open_db_if_exists() else {
            return;
        };
        if let Err(err) = db.with_tx(|tx| {
            let mut stmt = tx.prepare_cached("DELETE FROM context_blocks WHERE session_id = ?1")?;
            for sid in session_ids {
                stmt.execute(params![sid])?;
            }
            Ok(())
        }) {
            tracing::warn!(
                error = %err,
                count = session_ids.len(),
                "failed to delete context blocks from state.db"
            );
        }
    }

    pub fn write_kept_reply(&self, session_id: &str, text: &str) -> bool {
        self.write_kept_reply_with_vault(session_id, text, None, None)
    }

    pub fn write_kept_reply_with_vault(
        &self,
        session_id: &str,
        text: &str,
        vault: Option<&SessionVaultStore>,
        vault_scope_session_id: Option<&str>,
    ) -> bool {
        let Some(path) = kept_reply_path_for(&self.dir, session_id) else {
            return false;
        };
        let payload = scrub_for_context(
            text,
            session_id,
            "kept_reply",
            vault,
            vault_scope_session_id,
        );
        if write_bytes_atomic_0600(&path, payload.as_bytes()).is_ok() {
            true
        } else {
            self.delete_kept_reply(session_id);
            false
        }
    }

    pub fn read_kept_reply(&self, session_id: &str) -> Option<String> {
        let path = kept_reply_path_for(&self.dir, session_id)?;
        fs::read_to_string(path).ok()
    }

    pub fn delete_kept_reply(&self, session_id: &str) {
        if let Some(path) = kept_reply_path_for(&self.dir, session_id) {
            let _ = fs::remove_file(path);
        }
    }

    pub fn remove_context_dir(&self, session_id: &str) {
        let Some(ctx_dir) = context_dir_for(&self.dir, session_id) else {
            return;
        };
        let _ = fs::remove_dir_all(ctx_dir);
        self.delete_sessions_from_db(&[session_id.to_string()]);
    }

    pub fn persist_context_blocks(
        &self,
        session_id: &str,
        blocks: &[ExtractedBlock],
        rid: &str,
    ) -> Option<(usize, u64)> {
        self.persist_context_blocks_with_vault(session_id, blocks, rid, None, None)
    }

    pub fn persist_context_blocks_with_vault(
        &self,
        session_id: &str,
        blocks: &[ExtractedBlock],
        rid: &str,
        vault: Option<&SessionVaultStore>,
        vault_scope_session_id: Option<&str>,
    ) -> Option<(usize, u64)> {
        struct PreparedBlock<'a> {
            block_id: &'a str,
            kind: &'a str,
            scope: Option<&'a str>,
            label: Option<String>,
            bytes: usize,
            file_path: PathBuf,
        }

        if session_id.is_empty() || blocks.is_empty() {
            return None;
        }
        let ctx_dir = context_dir_for(&self.dir, session_id)?;
        let db = StateDb::open(&self.dir).ok()?;
        let now = now_ms();
        let mut written_files = 0usize;
        let mut written_bytes = 0u64;
        let mut created_files: Vec<PathBuf> = Vec::new();
        let mut valid_blocks: Vec<PreparedBlock<'_>> = Vec::with_capacity(blocks.len());

        for blk in blocks {
            if blk.block_id.is_empty() || !BLOCK_ID_RE.is_match(&blk.block_id) {
                continue;
            }
            let file_path = ctx_dir.join(format!("{}.txt", blk.block_id));
            let redacted_raw = scrub_for_context(
                &blk.raw,
                session_id,
                "context_block",
                vault,
                vault_scope_session_id,
            );
            let redacted_label = blk.label.as_deref().map(|label| {
                scrub_for_context(
                    label,
                    session_id,
                    "context_block",
                    vault,
                    vault_scope_session_id,
                )
                .into_owned()
            });
            let bytes = redacted_raw.len();
            let exists = file_path.exists();
            let should_write = if !exists {
                true
            } else if vault.is_some() {
                fs::read(&file_path).ok().as_deref() != Some(redacted_raw.as_bytes())
            } else {
                false
            };
            if should_write {
                if let Err(err) = write_bytes_atomic_0600(&file_path, redacted_raw.as_bytes()) {
                    tracing::warn!(
                        error = %err,
                        session_id,
                        path = %file_path.display(),
                        "failed to write context block file"
                    );
                    rollback_created_files(&created_files);
                    return None;
                }
                if !exists {
                    created_files.push(file_path.clone());
                }
                written_files += 1;
                written_bytes += bytes as u64;
            }
            valid_blocks.push(PreparedBlock {
                block_id: blk.block_id.as_str(),
                kind: blk.kind.as_str(),
                scope: blk.scope.as_deref(),
                label: redacted_label,
                bytes,
                file_path,
            });
        }

        if valid_blocks.is_empty() {
            return Some((written_files, written_bytes));
        }

        if let Err(err) = db.with_tx(|tx| {
            let mut map: HashMap<String, (i64, ContextIndexEntry)> = HashMap::new();
            let mut next_ord = 0i64;
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT ord, block_id, entry_json
                     FROM context_blocks
                     WHERE session_id = ?1
                     ORDER BY ord ASC",
                )?;
                let mut rows = stmt.query(params![session_id])?;
                while let Some(row) = rows.next()? {
                    let ord: i64 = row.get(0)?;
                    let block_id: String = row.get(1)?;
                    let entry_json: String = row.get(2)?;
                    next_ord = next_ord.max(ord.saturating_add(1));
                    if !block_id.is_empty()
                        && let Ok(entry) = serde_json::from_str::<ContextIndexEntry>(&entry_json)
                    {
                        map.insert(block_id, (ord, entry));
                    }
                }
            }

            let mut upserts: Vec<(i64, String, String)> = Vec::new();
            for blk in &valid_blocks {
                let bytes = blk.bytes;
                let prev = map.get(blk.block_id);
                let next_rid = prev
                    .map(|(_, p)| p.rid.as_str())
                    .filter(|r| !r.is_empty() && *r != "-")
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| {
                        if rid.is_empty() {
                            "-".to_string()
                        } else {
                            rid.to_string()
                        }
                    });
                let next_kind = if !blk.kind.is_empty() {
                    blk.kind.to_string()
                } else {
                    prev.map(|(_, p)| p.kind.clone())
                        .unwrap_or_else(|| "system-reminder".to_string())
                };
                let next_scope = blk
                    .scope
                    .map(ToOwned::to_owned)
                    .or_else(|| prev.and_then(|(_, p)| p.scope.clone()));
                let next_label = blk
                    .label
                    .clone()
                    .or_else(|| prev.and_then(|(_, p)| p.label.clone()));
                let changed = match prev {
                    None => true,
                    Some((_, p)) => {
                        p.rid != next_rid
                            || p.bytes != bytes
                            || p.kind != next_kind
                            || p.scope != next_scope
                            || p.label != next_label
                    }
                };
                if changed {
                    let (ord, extracted_at) = match prev {
                        Some((old_ord, old_entry)) => (*old_ord, old_entry.extracted_at),
                        None => {
                            let o = next_ord;
                            next_ord = next_ord.saturating_add(1);
                            (o, now)
                        }
                    };
                    let entry = ContextIndexEntry {
                        block_id: blk.block_id.to_string(),
                        kind: next_kind,
                        scope: next_scope,
                        label: next_label,
                        bytes,
                        rid: next_rid,
                        extracted_at,
                        file_path: blk.file_path.to_string_lossy().to_string(),
                    };
                    let entry_json = serde_json::to_string(&entry)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                    upserts.push((ord, blk.block_id.to_string(), entry_json));
                    map.insert(blk.block_id.to_string(), (ord, entry));
                }
            }

            if !upserts.is_empty() {
                let mut stmt = tx.prepare_cached(
                    "INSERT OR REPLACE INTO context_blocks (session_id, ord, block_id, entry_json)
                     VALUES (?1, ?2, ?3, ?4)",
                )?;
                for (ord, block_id, entry_json) in &upserts {
                    stmt.execute(params![session_id, ord, block_id, entry_json])?;
                }
            }
            Ok(())
        }) {
            rollback_created_files(&created_files);
            tracing::warn!(
                error = %err,
                session_id,
                created = created_files.len(),
                "failed to persist context blocks to state.db"
            );
            return None;
        }

        Some((written_files, written_bytes))
    }

    pub fn should_trigger_cleanup(&self, written_bytes: u64) -> bool {
        if self.max_dirs.is_none() && self.max_bytes.is_none() {
            return false;
        }
        let Ok(mut state) = self.lock.lock() else {
            return false;
        };
        state.0 += 1;
        state.1 += written_bytes;
        let count_trigger = self
            .max_dirs
            .map(|d| 25.min(1.max(d / 2)))
            .unwrap_or(usize::MAX);
        let bytes_trigger = self
            .max_bytes
            .map(|b| (8 * 1024 * 1024).min(1.max(b / 2)))
            .unwrap_or(u64::MAX);
        if state.0 >= count_trigger || state.1 >= bytes_trigger {
            *state = (0, 0);
            true
        } else {
            false
        }
    }

    pub fn cleanup_context_dirs(
        &self,
        now: i64,
        branches: &[BranchRecord],
        pinned_sessions: &HashSet<String>,
    ) -> ContextCleanupStats {
        let mut out = ContextCleanupStats::default();
        if self.orphan_ms.is_none() && self.max_dirs.is_none() && self.max_bytes.is_none() {
            return out;
        }

        let mut branch_at_by_sid: HashMap<String, i64> = HashMap::new();
        let mut pinned = pinned_sessions.clone();
        for b in branches {
            let prev = branch_at_by_sid.get(&b.session_id).copied().unwrap_or(0);
            if b.at > prev {
                branch_at_by_sid.insert(b.session_id.clone(), b.at);
            }
            if b.kept == Some(true) {
                pinned.insert(b.session_id.clone());
            }
        }

        struct DirInfo {
            name: String,
            path: PathBuf,
            bytes: u64,
            last_active_ms: i64,
            is_pinned: bool,
            is_orphan: bool,
        }

        let context_root = self.dir.join("context");
        let mut remaining = Vec::new();
        let mut total_bytes = 0u64;
        let mut removed_sids: Vec<String> = Vec::new();
        let mut live_disk_sids: HashSet<String> = HashSet::new();

        let scan_succeeded = match fs::read_dir(&context_root) {
            Ok(entries) => {
                for ent in entries.flatten() {
                    let Ok(ft) = ent.file_type() else {
                        continue;
                    };
                    if !ft.is_dir() {
                        continue;
                    }
                    let name = ent.file_name().to_string_lossy().to_string();
                    let ctx_dir = ent.path();
                    let Ok(dir_meta) = fs::symlink_metadata(&ctx_dir) else {
                        live_disk_sids.insert(name);
                        continue;
                    };
                    if !dir_meta.is_dir() {
                        continue;
                    }
                    let mut newest_file_mtime = -1i64;
                    let mut dir_bytes = 0u64;
                    if let Ok(children) = fs::read_dir(&ctx_dir) {
                        for child in children.flatten() {
                            if let Ok(st) = fs::symlink_metadata(child.path())
                                && st.is_file()
                            {
                                dir_bytes += st.len();
                                if let Ok(m) = st.modified()
                                    && let Ok(d) = m.duration_since(UNIX_EPOCH)
                                {
                                    let ms = d.as_millis() as i64;
                                    if ms > newest_file_mtime {
                                        newest_file_mtime = ms;
                                    }
                                }
                            }
                        }
                    }
                    let newest_mtime = if newest_file_mtime >= 0 {
                        newest_file_mtime
                    } else {
                        dir_meta
                            .modified()
                            .ok()
                            .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
                            .map(|d| d.as_millis() as i64)
                            .unwrap_or(0)
                    };
                    let in_book = branch_at_by_sid.contains_key(&name);
                    let is_pinned = pinned.contains(&name);
                    let is_orphan = !in_book && !is_pinned;
                    if is_orphan
                        && let Some(orphan_ttl) = self.orphan_ms
                        && (orphan_ttl == 0
                            || now.saturating_sub(newest_mtime) >= orphan_ttl as i64)
                        && fs::remove_dir_all(&ctx_dir).is_ok()
                    {
                        out.removed += 1;
                        out.orphans_removed += 1;
                        out.bytes += dir_bytes;
                        removed_sids.push(name);
                        continue;
                    }
                    let last_active_ms =
                        newest_mtime.max(branch_at_by_sid.get(&name).copied().unwrap_or(0));
                    total_bytes += dir_bytes;
                    live_disk_sids.insert(name.clone());
                    remaining.push(DirInfo {
                        name,
                        path: ctx_dir,
                        bytes: dir_bytes,
                        last_active_ms,
                        is_pinned,
                        is_orphan,
                    });
                }
                true
            }
            Err(_) => !context_root.exists(),
        };

        let mut total_dirs = remaining.len();
        let over_dirs = |n: usize| self.max_dirs.is_some_and(|cap| n > cap);
        let over_bytes = |b: u64| self.max_bytes.is_some_and(|cap| b > cap);

        if over_dirs(total_dirs) || over_bytes(total_bytes) {
            let mut evictable: Vec<DirInfo> =
                remaining.into_iter().filter(|d| !d.is_pinned).collect();
            evictable.sort_by(|a, b| {
                b.is_orphan
                    .cmp(&a.is_orphan)
                    .then_with(|| a.last_active_ms.cmp(&b.last_active_ms))
                    .then_with(|| a.name.cmp(&b.name))
            });
            for victim in evictable {
                if !over_dirs(total_dirs) && !over_bytes(total_bytes) {
                    break;
                }
                if fs::remove_dir_all(&victim.path).is_ok() {
                    out.removed += 1;
                    out.evicted += 1;
                    out.bytes += victim.bytes;
                    total_dirs = total_dirs.saturating_sub(1);
                    total_bytes = total_bytes.saturating_sub(victim.bytes);
                    live_disk_sids.remove(&victim.name);
                    removed_sids.push(victim.name);
                }
            }
        }

        if let Some(db) = self.open_db_if_exists()
            && let Err(err) = db.with_tx(|tx| {
                let mut to_delete: HashSet<String> = removed_sids.into_iter().collect();
                if scan_succeeded {
                    let mut stmt =
                        tx.prepare_cached("SELECT DISTINCT session_id FROM context_blocks")?;
                    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                    for row in rows {
                        let sid = row?;
                        if !pinned.contains(&sid)
                            && !live_disk_sids.contains(&sid)
                            && !context_dir_for(&self.dir, &sid).is_some_and(|p| p.is_dir())
                        {
                            to_delete.insert(sid);
                        }
                    }
                }
                if !to_delete.is_empty() {
                    let mut del =
                        tx.prepare_cached("DELETE FROM context_blocks WHERE session_id = ?1")?;
                    let mut sorted: Vec<String> = to_delete.into_iter().collect();
                    sorted.sort();
                    for sid in sorted {
                        del.execute(params![sid])?;
                    }
                }
                Ok(())
            })
        {
            tracing::warn!(
                error = %err,
                "failed to sync pruned context blocks in state.db"
            );
        }

        out.kept = total_dirs;
        out.kept_bytes = total_bytes;
        out
    }

    pub fn read_context_block_response(
        &self,
        session_id: &str,
        args: &Value,
    ) -> ContextReadOutcome {
        let mut bad_limit = false;
        let mut max_bytes = MAX_PAGE_BYTES;
        if let Some(lim_val) = args.get("limit")
            && !lim_val.is_null()
        {
            match lim_val.as_f64() {
                Some(n) if n.is_finite() && (n.floor() as isize) >= MIN_LIMIT_BYTES as isize => {
                    max_bytes = (n.floor() as usize).min(MAX_PAGE_BYTES);
                }
                _ => {
                    bad_limit = true;
                    max_bytes = 0;
                }
            }
        }

        let block_id = args
            .get("block_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let ctx_dir = context_dir_for(&self.dir, session_id);

        if block_id.is_empty() {
            if bad_limit || max_bytes < MIN_LIMIT_BYTES {
                return bounded_context_error("limit too small", "", 0);
            }
            let list: Vec<ContextIndexEntry> = if ctx_dir.is_some()
                && let Some(db) = self.open_db_if_exists()
            {
                db.with_conn(|conn| {
                    let mut stmt = conn.prepare_cached(
                        "SELECT entry_json FROM context_blocks
                         WHERE session_id = ?1
                         ORDER BY ord ASC",
                    )?;
                    let rows =
                        stmt.query_map(params![session_id], |row| row.get::<_, String>(0))?;
                    rows.collect::<rusqlite::Result<Vec<String>>>()
                })
                .ok()
                .map(|rows| {
                    rows.into_iter()
                        .filter_map(|raw| serde_json::from_str::<ContextIndexEntry>(&raw).ok())
                        .collect()
                })
                .unwrap_or_default()
            } else {
                Vec::new()
            };
            let has_compaction_boundary = list.iter().any(|item| {
                item.scope.as_deref() == Some("before-compaction")
                    || item.kind == "compaction-summary"
                    || item.kind == "compaction-restored-files"
            });
            let entries: Vec<Value> = list
                .iter()
                .map(|item| {
                    let mut m = Map::new();
                    m.insert("block_id".into(), json!(item.block_id));
                    m.insert("kind".into(), json!(item.kind));
                    if let Some(sc) = &item.scope {
                        m.insert("scope".into(), json!(sc));
                    }
                    if let Some(lb) = &item.label {
                        m.insert("label".into(), json!(lb));
                    }
                    m.insert("bytes".into(), json!(item.bytes));
                    m.insert("rid".into(), json!(item.rid));
                    m.insert("file_path".into(), json!(item.file_path));
                    Value::Object(m)
                })
                .collect();

            let catalog_of = |blocks: &[Value], total_opt: Option<usize>| -> String {
                let mut m = Map::new();
                if has_compaction_boundary {
                    m.insert("has_compaction_boundary".into(), json!(true));
                }
                m.insert("blocks".into(), Value::Array(blocks.to_vec()));
                if let Some(total) = total_opt {
                    m.insert("total_blocks".into(), json!(total));
                    m.insert("truncated".into(), json!(true));
                }
                Value::Object(m).to_string()
            };

            let full_json = catalog_of(&entries, None);
            if full_json.len() <= max_bytes {
                return ContextReadOutcome {
                    text: full_json,
                    is_error: false,
                };
            }

            let mut newest_first: Vec<Value> = Vec::new();
            for item in entries.iter().rev() {
                let mut cand = newest_first.clone();
                cand.push(item.clone());
                if catalog_of(&cand, Some(entries.len())).len() <= max_bytes {
                    newest_first.push(item.clone());
                } else {
                    break;
                }
            }
            newest_first.reverse();
            let trunc_json = catalog_of(&newest_first, Some(entries.len()));
            if trunc_json.len() <= max_bytes {
                return ContextReadOutcome {
                    text: trunc_json,
                    is_error: false,
                };
            }
            if !entries.is_empty() {
                return bounded_context_error("limit too small for context catalog", "", max_bytes);
            }
            return ContextReadOutcome {
                text: r#"{"blocks":[]}"#.to_string(),
                is_error: false,
            };
        }

        let Some(ctx_dir) = ctx_dir else {
            return bounded_context_error("context block not found", block_id, max_bytes);
        };
        if !BLOCK_ID_RE.is_match(block_id) {
            return bounded_context_error("context block not found", block_id, max_bytes);
        }
        let file_path = ctx_dir.join(format!("{block_id}.txt"));
        if !file_path.exists() {
            return bounded_context_error("context block not found", block_id, max_bytes);
        }
        if bad_limit || max_bytes < MIN_LIMIT_BYTES {
            return bounded_context_error("limit too small", "", 0);
        }

        let mut offset = 0usize;
        if let Some(off_val) = args.get("offset")
            && !off_val.is_null()
        {
            match off_val.as_f64() {
                Some(n) if n.is_finite() && n >= 0.0 => {
                    offset = n.floor() as usize;
                }
                _ => {
                    return bounded_context_error("invalid offset", "", max_bytes);
                }
            }
        }

        let Ok(buf) = fs::read(&file_path) else {
            return bounded_context_error("context block not found", block_id, max_bytes);
        };
        let total_bytes = buf.len();
        offset = offset.min(total_bytes);
        let mut align_fwd = 0;
        while offset < total_bytes && align_fwd < 3 && (buf[offset] & 0xc0) == 0x80 {
            offset += 1;
            align_fwd += 1;
        }

        let entry: Option<ContextIndexEntry> = self
            .open_db_if_exists()
            .and_then(|db| {
                db.with_conn(|conn| {
                    conn.query_row(
                        "SELECT entry_json FROM context_blocks
                         WHERE session_id = ?1 AND block_id = ?2",
                        params![session_id, block_id],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()
                })
                .ok()
                .flatten()
            })
            .and_then(|raw| serde_json::from_str::<ContextIndexEntry>(&raw).ok());
        let file_path_str = file_path.to_string_lossy().to_string();

        let make_page = |end: usize| -> String {
            let next_offset = (end < total_bytes).then_some(end);
            let content = String::from_utf8_lossy(&buf[offset..end]);
            let mut m = Map::new();
            m.insert("block_id".into(), json!(block_id));
            m.insert(
                "kind".into(),
                json!(
                    entry
                        .as_ref()
                        .map(|e| e.kind.as_str())
                        .unwrap_or("system-reminder")
                ),
            );
            if let Some(sc) = entry.as_ref().and_then(|e| e.scope.as_deref()) {
                m.insert("scope".into(), json!(sc));
            }
            if let Some(lb) = entry.as_ref().and_then(|e| e.label.as_deref()) {
                m.insert("label".into(), json!(lb));
            }
            m.insert(
                "rid".into(),
                json!(entry.as_ref().map(|e| e.rid.as_str()).unwrap_or("-")),
            );
            m.insert("offset".into(), json!(offset));
            m.insert("next_offset".into(), json!(next_offset));
            m.insert("total_bytes".into(), json!(total_bytes));
            m.insert("file_path".into(), json!(file_path_str));
            m.insert("content".into(), json!(content));
            Value::Object(m).to_string()
        };

        let mut hi = (total_bytes - offset).min(max_bytes);
        let mut best_end = utf8_safe_end(&buf, offset, offset + hi);
        let mut best_json = make_page(best_end);

        if best_json.len() > max_bytes {
            let mut lo = 0usize;
            best_end = offset;
            best_json = make_page(offset);
            while lo <= hi {
                let mid = (lo + hi) / 2;
                let cand_end = utf8_safe_end(&buf, offset, offset + mid);
                let cand_json = make_page(cand_end);
                if cand_json.len() <= max_bytes {
                    best_end = cand_end;
                    best_json = cand_json;
                    lo = mid + 1;
                } else {
                    if mid == 0 {
                        break;
                    }
                    hi = mid - 1;
                }
            }
        }

        if best_json.len() > max_bytes || (offset < total_bytes && best_end <= offset) {
            return bounded_context_error("limit too small for context block page", "", max_bytes);
        }
        ContextReadOutcome {
            text: best_json,
            is_error: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn sample_block(
        block_id: &str,
        kind: &str,
        scope: Option<&str>,
        label: Option<&str>,
        raw: &str,
    ) -> ExtractedBlock {
        ExtractedBlock {
            block_id: block_id.to_string(),
            kind: kind.to_string(),
            scope: scope.map(ToOwned::to_owned),
            label: label.map(ToOwned::to_owned),
            bytes: raw.len(),
            raw: raw.to_string(),
        }
    }

    fn sample_branch(session_id: &str, at: i64, kept: Option<bool>) -> BranchRecord {
        BranchRecord {
            session_id: session_id.to_string(),
            items: 1,
            turn_items: None,
            v: None,
            chain: "c1".to_string(),
            reply: String::new(),
            usage: None,
            model: "m1".to_string(),
            backend: None,
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: None,
            client_session_fp: None,
            kept,
            deferred_notices: None,
            archived_at: None,
        }
    }

    fn db_rows_for(dir: &Path, session_id: &str) -> Vec<(i64, String, Value)> {
        let db = StateDb::open(dir).expect("open state db");
        db.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT ord, block_id, entry_json
                 FROM context_blocks
                 WHERE session_id = ?1
                 ORDER BY ord ASC",
            )?;
            let iter = stmt.query_map(params![session_id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;
            iter.collect::<rusqlite::Result<Vec<_>>>()
        })
        .expect("query context_blocks")
        .into_iter()
        .map(|(ord, bid, raw)| {
            let parsed: Value = serde_json::from_str(&raw).expect("valid entry json");
            (ord, bid, parsed)
        })
        .collect()
    }

    fn db_session_ids(dir: &Path) -> Vec<String> {
        let db = StateDb::open(dir).expect("open state db");
        db.with_conn(|conn| {
            let mut stmt =
                conn.prepare("SELECT DISTINCT session_id FROM context_blocks ORDER BY session_id")?;
            let iter = stmt.query_map([], |row| row.get::<_, String>(0))?;
            iter.collect::<rusqlite::Result<Vec<_>>>()
        })
        .expect("query distinct sessions")
    }

    #[test]
    fn persist_lists_in_order_writes_0600_without_index_json_and_pages_utf8() {
        let tmp = tempdir().expect("tempdir");
        let writer = ContextStore::new(tmp.path(), Some(3_600_000), Some(50), Some(16 * 1024));
        let utf8_body = "第一段中文内容\n".repeat(60);
        let blk_z = sample_block("cb-z", "system-reminder", Some("env"), None, "payload-z");
        let blk_a = sample_block(
            "cb-a",
            "compaction-summary",
            Some("before-compaction"),
            Some("v1"),
            &utf8_body,
        );

        let (written_files, written_bytes) = writer
            .persist_context_blocks("sess-alpha", &[blk_z, blk_a], "rid-1")
            .expect("first persist");
        assert_eq!(written_files, 2);
        assert_eq!(written_bytes, ("payload-z".len() + utf8_body.len()) as u64);

        let ctx_dir = context_dir_for(tmp.path(), "sess-alpha").expect("ctx dir");
        assert!(
            !ctx_dir.join("index.json").exists(),
            "index.json must not exist"
        );
        for bid in ["cb-z", "cb-a"] {
            let p = ctx_dir.join(format!("{bid}.txt"));
            assert!(p.is_file(), "expected block file {bid}.txt");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::metadata(&p).expect("metadata").permissions().mode() & 0o777;
                assert_eq!(mode, 0o600, "{bid}.txt must be 0600, got {mode:o}");
            }
        }

        // Updating cb-a must keep its original ord and rid; cb-m appends at ord 2.
        let blk_a_v2 = sample_block(
            "cb-a",
            "compaction-summary",
            Some("before-compaction"),
            Some("v2"),
            &utf8_body,
        );
        let blk_m = sample_block("cb-m", "system-reminder", None, None, "payload-m");
        let (written2, _) = writer
            .persist_context_blocks("sess-alpha", &[blk_a_v2, blk_m], "rid-2")
            .expect("second persist");
        assert_eq!(written2, 1);
        assert!(!ctx_dir.join("index.json").exists());

        let rows = db_rows_for(tmp.path(), "sess-alpha");
        let ordered_ids: Vec<&str> = rows.iter().map(|(_, bid, _)| bid.as_str()).collect();
        let ords: Vec<i64> = rows.iter().map(|(ord, _, _)| *ord).collect();
        assert_eq!(ordered_ids, vec!["cb-z", "cb-a", "cb-m"]);
        assert_eq!(ords, vec![0, 1, 2]);
        assert_eq!(rows[1].2["rid"], json!("rid-1"));
        assert_eq!(rows[1].2["label"], json!("v2"));
        assert_eq!(rows[2].2["rid"], json!("rid-2"));

        // Duplicate block_id in one batch preserves first ord and keeps latest metadata.
        let blk_d1 = sample_block("cb-dup", "system-reminder", None, Some("first"), "dup-body");
        let blk_d2 = sample_block(
            "cb-dup",
            "system-reminder",
            None,
            Some("second"),
            "dup-body",
        );
        writer
            .persist_context_blocks("sess-dup", &[blk_d1, blk_d2], "rid-dup")
            .expect("dup persist");
        let dup_rows = db_rows_for(tmp.path(), "sess-dup");
        assert_eq!(dup_rows.len(), 1);
        assert_eq!(dup_rows[0].0, 0);
        assert_eq!(dup_rows[0].2["label"], json!("second"));

        // Fresh ContextStore instance lists in insertion order and pages UTF-8 cleanly.
        let reader = ContextStore::new(tmp.path(), None, None, None);
        let catalog = reader.read_context_block_response("sess-alpha", &json!({ "limit": 4096 }));
        assert!(!catalog.is_error, "catalog error: {}", catalog.text);
        let catalog_json: Value = serde_json::from_str(&catalog.text).expect("valid catalog");
        assert_eq!(catalog_json["has_compaction_boundary"], json!(true));
        let listed_ids: Vec<&str> = catalog_json["blocks"]
            .as_array()
            .expect("blocks array")
            .iter()
            .map(|b| b["block_id"].as_str().expect("block_id"))
            .collect();
        assert_eq!(listed_ids, vec!["cb-z", "cb-a", "cb-m"]);

        let mut offset = Some(0usize);
        let mut reassembled = String::new();
        let mut pages = 0usize;
        while let Some(off) = offset {
            let page = reader.read_context_block_response(
                "sess-alpha",
                &json!({ "block_id": "cb-a", "offset": off, "limit": 512 }),
            );
            assert!(!page.is_error, "page error: {}", page.text);
            assert!(page.text.len() <= 512);
            let pj: Value = serde_json::from_str(&page.text).expect("valid page json");
            assert_eq!(pj["rid"], json!("rid-1"));
            assert_eq!(pj["label"], json!("v2"));
            assert_eq!(pj["total_bytes"], json!(utf8_body.len()));
            assert!(Path::new(pj["file_path"].as_str().expect("file_path")).is_file());
            reassembled.push_str(pj["content"].as_str().expect("content"));
            offset = pj["next_offset"].as_u64().map(|n| n as usize);
            pages += 1;
        }
        assert!(pages > 1);
        assert_eq!(reassembled, utf8_body);

        // Positive offset past end clamps to total_bytes per existing contract.
        let past_end = reader.read_context_block_response(
            "sess-alpha",
            &json!({ "block_id": "cb-a", "offset": 999_999, "limit": 512 }),
        );
        assert!(!past_end.is_error);
        let past_json: Value = serde_json::from_str(&past_end.text).expect("valid past_end json");
        assert_eq!(past_json["offset"], json!(utf8_body.len()));
        assert_eq!(past_json["next_offset"], Value::Null);
        assert_eq!(past_json["content"], json!(""));

        // Disk-only .txt fallback still works when no DB row exists.
        let raw_path = context_dir_for(tmp.path(), "sess-raw")
            .expect("raw ctx dir")
            .join("cb-raw.txt");
        write_bytes_atomic_0600(&raw_path, b"raw-only-content").expect("write raw block");
        let raw_page =
            reader.read_context_block_response("sess-raw", &json!({ "block_id": "cb-raw" }));
        assert!(!raw_page.is_error);
        let raw_json: Value = serde_json::from_str(&raw_page.text).expect("valid raw page");
        assert_eq!(raw_json["kind"], json!("system-reminder"));
        assert_eq!(raw_json["rid"], json!("-"));
        assert_eq!(raw_json["content"], json!("raw-only-content"));
    }

    #[test]
    fn cleanup_context_dirs_syncs_db_for_orphans_evictions_and_stale_rows() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), Some(0), Some(1), None);
        let blk = sample_block("cb-1", "system-reminder", None, None, "hello-world");

        for sid in [
            "sess-orphan",
            "sess-evict",
            "sess-active",
            "sess-pinned",
            "sess-ghost",
            "sess-del",
        ] {
            store
                .persist_context_blocks(sid, std::slice::from_ref(&blk), "rid-c")
                .expect("persist session");
        }

        // Simulate external deletion of disk directories for sess-ghost and sess-pinned.
        fs::remove_dir_all(context_dir_for(tmp.path(), "sess-ghost").expect("ghost dir"))
            .expect("remove ghost dir");
        fs::remove_dir_all(context_dir_for(tmp.path(), "sess-pinned").expect("pinned dir"))
            .expect("remove pinned dir");

        // remove_context_dir removes both disk dir and DB rows; traversal input is ignored.
        store.remove_context_dir("sess-del");
        store.remove_context_dir("../evil");
        assert!(
            !context_dir_for(tmp.path(), "sess-del")
                .expect("del dir")
                .exists()
        );
        assert!(db_rows_for(tmp.path(), "sess-del").is_empty());

        let branches = vec![
            sample_branch("sess-evict", 100, None),
            sample_branch("sess-active", now_ms().saturating_add(10_000), None),
            sample_branch("sess-ghost", 200, None),
        ];
        let mut pinned = HashSet::new();
        pinned.insert("sess-pinned".to_string());

        let stats = store.cleanup_context_dirs(now_ms().saturating_add(20_000), &branches, &pinned);
        assert_eq!(stats.orphans_removed, 1);
        assert_eq!(stats.evicted, 1);
        assert_eq!(stats.kept, 1);
        assert!(
            !context_dir_for(tmp.path(), "sess-orphan")
                .expect("orphan")
                .exists()
        );
        assert!(
            !context_dir_for(tmp.path(), "sess-evict")
                .expect("evict")
                .exists()
        );
        assert!(
            context_dir_for(tmp.path(), "sess-active")
                .expect("active")
                .exists()
        );
        assert_eq!(
            db_session_ids(tmp.path()),
            vec!["sess-active".to_string(), "sess-pinned".to_string()]
        );

        // Removing the entire context/ root still purges non-pinned DB rows while preserving pinned.
        fs::remove_dir_all(tmp.path().join("context")).expect("remove context root");
        let _ = store.cleanup_context_dirs(now_ms().saturating_add(30_000), &[], &pinned);
        assert_eq!(db_session_ids(tmp.path()), vec!["sess-pinned".to_string()]);
    }

    #[test]
    fn rejects_traversal_invalid_ids_bad_offsets_and_missing_blocks() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);
        let blk = sample_block("cb-ok", "system-reminder", None, None, "valid-payload");

        assert!(context_dir_for(tmp.path(), "../evil").is_none());
        assert!(
            store
                .persist_context_blocks("../evil", std::slice::from_ref(&blk), "rid-x")
                .is_none()
        );
        store
            .persist_context_blocks("sess-neg", &[blk], "rid-ok")
            .expect("persist valid");

        for (sid, args) in [
            ("../evil", json!({ "block_id": "cb-ok" })),
            ("sess-neg", json!({ "block_id": "../secret" })),
            ("sess-neg", json!({ "block_id": "cb.bad" })),
            ("sess-neg", json!({ "block_id": "cb-missing" })),
            ("sess-neg", json!({ "block_id": "cb-ok", "offset": -1 })),
            ("sess-neg", json!({ "block_id": "cb-ok", "offset": "bad" })),
            ("sess-neg", json!({ "block_id": "cb-ok", "limit": 8 })),
        ] {
            let outcome = store.read_context_block_response(sid, &args);
            assert!(
                outcome.is_error,
                "expected is_error=true for sid={sid} args={args}, got {}",
                outcome.text
            );
            let parsed: Value = serde_json::from_str(&outcome.text).expect("valid error json");
            assert!(
                parsed.get("error").and_then(Value::as_str).is_some(),
                "missing error field in {}",
                outcome.text
            );
        }
    }

    #[test]
    fn persist_context_blocks_handles_empty_kind_fallback_and_rid_upgrade_without_rewrite() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);

        assert!(store.persist_context_blocks("", &[], "rid-empty").is_none());
        let invalid = sample_block("cb.invalid", "system-reminder", None, None, "ignored");
        assert_eq!(
            store.persist_context_blocks("sess-skip", &[invalid], "rid-skip"),
            Some((0, 0))
        );

        // Empty kind falls back to "system-reminder" when no prior row exists,
        // and preserves the existing kind when updating an existing row.
        let empty_kind_new = sample_block("cb-kind", "", None, None, "kind-body");
        let (wf1, wb1) = store
            .persist_context_blocks("sess-kind", &[empty_kind_new], "")
            .expect("persist empty kind");
        assert_eq!((wf1, wb1), (1, "kind-body".len() as u64));
        let rows1 = db_rows_for(tmp.path(), "sess-kind");
        assert_eq!(rows1[0].2["kind"], json!("system-reminder"));
        assert_eq!(rows1[0].2["rid"], json!("-"));

        let typed = sample_block("cb-typed", "compaction-summary", None, None, "typed-body");
        store
            .persist_context_blocks("sess-kind", &[typed], "rid-t1")
            .expect("persist typed");
        let empty_kind_upd = sample_block("cb-typed", "", None, Some("v2"), "typed-body");
        let (wf_upd, _) = store
            .persist_context_blocks("sess-kind", &[empty_kind_upd], "rid-t2")
            .expect("update with empty kind");
        assert_eq!(wf_upd, 0);
        let rows2 = db_rows_for(tmp.path(), "sess-kind");
        assert_eq!(rows2[1].2["kind"], json!("compaction-summary"));
        assert_eq!(rows2[1].2["label"], json!("v2"));
        assert_eq!(rows2[1].2["rid"], json!("rid-t1"));

        // Upgrading rid from "-" with unchanged content must update DB without rewriting .txt.
        let txt_path = context_dir_for(tmp.path(), "sess-kind")
            .expect("ctx dir")
            .join("cb-kind.txt");
        let meta_before = fs::metadata(&txt_path).expect("meta before");
        let mtime_before = meta_before.modified().expect("mtime before");
        #[cfg(unix)]
        let ino_before = {
            use std::os::unix::fs::MetadataExt;
            meta_before.ino()
        };
        let orig_extracted_at = rows1[0].2["extractedAt"].as_i64().expect("extractedAt");

        let same_blk = sample_block("cb-kind", "", None, None, "kind-body");
        let (wf_upgrade, wb_upgrade) = store
            .persist_context_blocks("sess-kind", std::slice::from_ref(&same_blk), "rid-upgraded")
            .expect("upgrade rid");
        assert_eq!((wf_upgrade, wb_upgrade), (0, 0));

        let meta_after = fs::metadata(&txt_path).expect("meta after");
        assert_eq!(meta_after.modified().expect("mtime after"), mtime_before);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(meta_after.ino(), ino_before);
        }
        let rows3 = db_rows_for(tmp.path(), "sess-kind");
        assert_eq!(rows3[0].0, 0);
        assert_eq!(rows3[0].2["rid"], json!("rid-upgraded"));
        assert_eq!(rows3[0].2["extractedAt"], json!(orig_extracted_at));

        // A subsequent persist with another rid and unchanged content must skip DB writes entirely.
        let db = StateDb::open(tmp.path()).expect("open db");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER deny_ctx_rewrite BEFORE INSERT ON context_blocks \
                 BEGIN SELECT RAISE(ABORT, 'unexpected rewrite'); END;",
            )
        })
        .expect("install rewrite guard trigger");
        let (wf_noop, wb_noop) = store
            .persist_context_blocks("sess-kind", &[same_blk], "rid-later")
            .expect("noop persist must not write DB");
        assert_eq!((wf_noop, wb_noop), (0, 0));
        let rows4 = db_rows_for(tmp.path(), "sess-kind");
        assert_eq!(rows4[0].2["rid"], json!("rid-upgraded"));
    }

    #[test]
    fn persist_context_blocks_rolls_back_created_files_on_db_and_write_failure() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);
        let ctx_dir = context_dir_for(tmp.path(), "sess-rb").expect("ctx dir");

        let blk_keep = sample_block("cb-keep", "system-reminder", None, None, "keep-body");
        store
            .persist_context_blocks("sess-rb", std::slice::from_ref(&blk_keep), "rid-1")
            .expect("seed existing block");

        let db = StateDb::open(tmp.path()).expect("open db");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER deny_ctx_insert BEFORE INSERT ON context_blocks \
                 BEGIN SELECT RAISE(ABORT, 'deny insert'); END;",
            )
        })
        .expect("install insert trigger");

        let blk_new_1 = sample_block("cb-new-1", "system-reminder", None, None, "new-1");
        let blk_new_2 = sample_block("cb-new-2", "system-reminder", None, None, "new-2");
        assert!(
            store
                .persist_context_blocks("sess-rb", &[blk_keep, blk_new_1, blk_new_2], "rid-fail")
                .is_none()
        );
        assert!(!ctx_dir.join("cb-new-1.txt").exists());
        assert!(!ctx_dir.join("cb-new-2.txt").exists());
        assert!(ctx_dir.join("cb-keep.txt").is_file());
        assert_eq!(
            fs::read_to_string(ctx_dir.join("cb-keep.txt")).expect("read keep"),
            "keep-body"
        );
        assert_eq!(db_rows_for(tmp.path(), "sess-rb").len(), 1);

        // Partial file-write failure in a batch must roll back earlier created files.
        let wf_dir = context_dir_for(tmp.path(), "sess-wf").expect("wf dir");
        fs::create_dir_all(wf_dir.join("cb-wf-fail.txt")).expect("create blocking dir");
        let blk_wf_ok = sample_block("cb-wf-ok", "system-reminder", None, None, "wf-ok");
        let blk_wf_fail = sample_block("cb-wf-fail", "system-reminder", None, None, "wf-fail");
        assert!(
            store
                .persist_context_blocks("sess-wf", &[blk_wf_ok, blk_wf_fail], "rid-wf")
                .is_none()
        );
        assert!(!wf_dir.join("cb-wf-ok.txt").exists());
    }

    #[test]
    fn cleanup_context_dirs_empty_dir_mtime_fallback_and_db_failure_safety() {
        let tmp = tempdir().expect("tempdir");
        let disabled = ContextStore::new(tmp.path(), None, None, None);
        assert!(!disabled.should_trigger_cleanup(1024));
        assert_eq!(
            disabled
                .cleanup_context_dirs(now_ms(), &[], &HashSet::new())
                .removed,
            0
        );

        let store = ContextStore::new(tmp.path(), Some(10_000), None, None);
        let empty_dir = context_dir_for(tmp.path(), "sess-empty").expect("empty ctx dir");
        fs::create_dir_all(&empty_dir).expect("create empty ctx dir");

        // Fresh empty dir uses dir_meta mtime fallback and stays below TTL.
        let fresh_stats =
            store.cleanup_context_dirs(now_ms().saturating_sub(60_000), &[], &HashSet::new());
        assert_eq!(fresh_stats.orphans_removed, 0);
        assert_eq!(fresh_stats.kept, 1);
        assert!(empty_dir.is_dir());

        // Aged empty dir falls back to dir_meta mtime and is removed as an orphan.
        let old_stats =
            store.cleanup_context_dirs(now_ms().saturating_add(60_000), &[], &HashSet::new());
        assert_eq!(old_stats.orphans_removed, 1);
        assert_eq!(old_stats.removed, 1);
        assert_eq!(old_stats.bytes, 0);
        assert!(!empty_dir.exists());

        // DB delete failures in remove_context_dir and cleanup_context_dirs must not panic
        // and must leave DB rows intact when the trigger aborts.
        let blk = sample_block("cb-lock", "system-reminder", None, None, "payload-lock");
        store
            .persist_context_blocks("sess-lock-del", std::slice::from_ref(&blk), "rid-l1")
            .expect("persist lock del");
        store
            .persist_context_blocks("sess-lock-orphan", std::slice::from_ref(&blk), "rid-l2")
            .expect("persist lock orphan");
        store
            .persist_context_blocks("sess-kept-branch", &[blk], "rid-l3")
            .expect("persist kept branch");

        let db = StateDb::open(tmp.path()).expect("open db");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER deny_ctx_delete BEFORE DELETE ON context_blocks \
                 BEGIN SELECT RAISE(ABORT, 'deny delete'); END;",
            )
        })
        .expect("install delete trigger");

        store.remove_context_dir("sess-lock-del");
        assert!(
            !context_dir_for(tmp.path(), "sess-lock-del")
                .expect("del dir")
                .exists()
        );
        assert_eq!(db_rows_for(tmp.path(), "sess-lock-del").len(), 1);

        let branches = vec![sample_branch("sess-kept-branch", 1, Some(true))];
        let lock_stats =
            store.cleanup_context_dirs(now_ms().saturating_add(60_000), &branches, &HashSet::new());
        assert_eq!(lock_stats.orphans_removed, 1);
        assert!(
            context_dir_for(tmp.path(), "sess-kept-branch")
                .expect("kept")
                .is_dir()
        );
        assert_eq!(
            db_session_ids(tmp.path()),
            vec![
                "sess-kept-branch".to_string(),
                "sess-lock-del".to_string(),
                "sess-lock-orphan".to_string(),
            ]
        );
    }

    #[test]
    fn read_context_block_response_without_state_db_falls_back_to_empty_catalog_and_raw_file() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);
        assert!(!tmp.path().join(STATE_DB_FILENAME).exists());

        let empty_catalog = store.read_context_block_response("sess-nodb", &json!({}));
        assert!(!empty_catalog.is_error);
        assert_eq!(empty_catalog.text, r#"{"blocks":[]}"#);
        assert!(!tmp.path().join(STATE_DB_FILENAME).exists());

        let raw_path = context_dir_for(tmp.path(), "sess-nodb")
            .expect("ctx dir")
            .join("cb-nodb.txt");
        write_bytes_atomic_0600(&raw_path, b"raw-without-db").expect("write raw file");

        let raw_page =
            store.read_context_block_response("sess-nodb", &json!({ "block_id": "cb-nodb" }));
        assert!(!raw_page.is_error);
        let parsed: Value = serde_json::from_str(&raw_page.text).expect("valid page json");
        assert_eq!(parsed["kind"], json!("system-reminder"));
        assert_eq!(parsed["rid"], json!("-"));
        assert_eq!(parsed["content"], json!("raw-without-db"));

        let catalog_after = store.read_context_block_response("sess-nodb", &json!({}));
        assert!(!catalog_after.is_error);
        assert_eq!(catalog_after.text, r#"{"blocks":[]}"#);
        assert!(!tmp.path().join(STATE_DB_FILENAME).exists());

        // Catalog truncation and tiny-limit error handling with persisted blocks.
        let writer = ContextStore::new(tmp.path(), None, Some(4), Some(32));
        assert!(writer.should_trigger_cleanup(20));
        assert!(!writer.should_trigger_cleanup(1));
        assert!(writer.should_trigger_cleanup(1));

        assert!(writer.write_kept_reply("sess-kr", "kept-text"));
        assert_eq!(
            writer.read_kept_reply("sess-kr").as_deref(),
            Some("kept-text")
        );
        writer.delete_kept_reply("sess-kr");
        assert!(writer.read_kept_reply("sess-kr").is_none());
        assert!(!writer.write_kept_reply("../evil", "nope"));

        let blocks: Vec<ExtractedBlock> = (0..5)
            .map(|i| {
                sample_block(
                    &format!("cb-trunc-{i}"),
                    "system-reminder",
                    Some("env"),
                    Some("lbl"),
                    "payload-body",
                )
            })
            .collect();
        writer
            .persist_context_blocks("sess-trunc", &blocks, "rid-tr")
            .expect("persist trunc blocks");
        let trunc = writer.read_context_block_response("sess-trunc", &json!({ "limit": 300 }));
        assert!(!trunc.is_error);
        let trunc_json: Value = serde_json::from_str(&trunc.text).expect("valid trunc json");
        assert_eq!(trunc_json["truncated"], json!(true));
        assert_eq!(trunc_json["total_blocks"], json!(5));
        assert!(trunc.text.len() <= 300);

        let too_small_catalog =
            writer.read_context_block_response("sess-trunc", &json!({ "limit": 32 }));
        assert!(too_small_catalog.is_error);
        assert!(too_small_catalog.text.contains("limit_too_small"));

        let tiny_catalog = writer.read_context_block_response("sess-trunc", &json!({ "limit": 8 }));
        assert!(tiny_catalog.is_error);
        assert_eq!(tiny_catalog.text, r#"{"error":"limit_too_small"}"#);

        let utf8 = "中".as_bytes();
        assert_eq!(utf8_safe_end(utf8, 0, 2), 0);
        assert_eq!(utf8_safe_end(utf8, 0, 3), 3);
    }

    #[derive(Default)]
    struct WarnMessageVisitor(Option<String>);

    impl tracing::field::Visit for WarnMessageVisitor {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "message" {
                self.0 = Some(value.to_string());
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    struct WarnCapture {
        messages: Arc<Mutex<Vec<String>>>,
    }

    impl tracing::Subscriber for WarnCapture {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            let mut visitor = WarnMessageVisitor::default();
            event.record(&mut visitor);
            if let Some(msg) = visitor.0 {
                self.messages.lock().expect("lock warn messages").push(msg);
            }
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    fn capture_warn_messages(f: impl FnOnce()) -> Vec<String> {
        let messages = Arc::new(Mutex::new(Vec::new()));
        let subscriber = WarnCapture {
            messages: Arc::clone(&messages),
        };
        tracing::subscriber::with_default(subscriber, f);
        messages.lock().expect("lock warn messages").clone()
    }

    #[test]
    fn rollback_created_files_ignores_not_found_and_warns_on_other_errors() {
        let tmp = tempdir().expect("tempdir");
        let missing = tmp.path().join("missing.txt");
        let missing_warns = capture_warn_messages(|| {
            rollback_created_files(&[missing]);
        });
        assert!(
            missing_warns.is_empty(),
            "expected no warning for missing file, got {missing_warns:?}"
        );

        let dir_path = tmp.path().join("not-a-file");
        fs::create_dir(&dir_path).expect("create blocking dir");
        let dir_warns = capture_warn_messages(|| {
            rollback_created_files(std::slice::from_ref(&dir_path));
        });
        assert!(
            dir_warns
                .iter()
                .any(|m| m.contains("failed to roll back newly created context block file")),
            "expected rollback warning for non-file path, got {dir_warns:?}"
        );
        assert!(dir_path.is_dir());
    }

    #[test]
    fn persist_context_blocks_returns_none_and_warns_when_file_write_fails() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);
        let ctx_dir = context_dir_for(tmp.path(), "sess-wf-file").expect("ctx dir");
        fs::create_dir_all(tmp.path().join("context")).expect("create context root");
        fs::write(&ctx_dir, b"not-a-dir").expect("create blocking file at context dir");

        let blk = sample_block("cb-wf-err", "system-reminder", None, None, "payload");
        let warns = capture_warn_messages(|| {
            assert!(
                store
                    .persist_context_blocks("sess-wf-file", &[blk], "rid-wf-err")
                    .is_none()
            );
        });
        assert!(
            warns
                .iter()
                .any(|m| m.contains("failed to write context block file")),
            "expected write failure warning, got {warns:?}"
        );
        assert!(ctx_dir.is_file());
        assert!(db_rows_for(tmp.path(), "sess-wf-file").is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_context_dirs_empty_dir_pre_epoch_mtime_defaults_to_zero() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), Some(10), None, None);
        let empty_dir = context_dir_for(tmp.path(), "sess-pre-epoch").expect("ctx dir");
        fs::create_dir_all(&empty_dir).expect("create empty ctx dir");
        fs::File::open(&empty_dir)
            .expect("open empty ctx dir")
            .set_modified(UNIX_EPOCH - std::time::Duration::from_secs(1))
            .expect("set pre-epoch mtime");
        let modified = fs::symlink_metadata(&empty_dir)
            .expect("empty dir metadata")
            .modified()
            .expect("empty dir mtime");
        assert!(modified.duration_since(UNIX_EPOCH).is_err());

        let stats = store.cleanup_context_dirs(10, &[], &HashSet::new());
        assert_eq!(stats.removed, 1);
        assert_eq!(stats.orphans_removed, 1);
        assert_eq!(stats.kept, 0);
        assert!(!empty_dir.exists());
    }

    #[test]
    fn persist_context_blocks_with_vault_redacts_parent_scope_label_and_pages_consistently() {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);
        let vault = SessionVaultStore::new();
        let sk_secret = "sk-testvault000000000001";
        let gh_secret = "ghp_testvault0000000000000001";
        let aws_secret = ["AKIA", "EXAMPLE000000001"].concat();
        let filler = "context-line-中文填充内容\n".repeat(1200);
        let raw_body =
            format!("header api={sk_secret}\n{filler}gh={gh_secret}\naws={aws_secret}\n");
        assert!(raw_body.len() > 32 * 1024);
        let raw_label = format!("diag {sk_secret}");
        let blk = sample_block(
            "cb-secret-large",
            "system-reminder",
            Some("env"),
            Some(&raw_label),
            &raw_body,
        );

        let (written_files, written_bytes) = store
            .persist_context_blocks_with_vault(
                "child-sess",
                &[blk],
                "rid-vault",
                Some(&vault),
                Some("parent-sess"),
            )
            .expect("persist with vault");

        let file_path = context_dir_for(tmp.path(), "child-sess")
            .expect("ctx dir")
            .join("cb-secret-large.txt");
        let disk_text = fs::read_to_string(&file_path).expect("read persisted block");
        let disk_len = disk_text.len();
        assert_eq!(written_files, 1);
        assert_eq!(written_bytes, disk_len as u64);
        assert!(disk_text.contains("$MOLTEN_VAULT_"));
        for secret in [sk_secret, gh_secret, aws_secret.as_str()] {
            assert!(
                !disk_text.contains(secret),
                "disk file leaked plaintext credential"
            );
        }

        let rows = db_rows_for(tmp.path(), "child-sess");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].2["bytes"], json!(disk_len));
        let stored_label = rows[0].2["label"].as_str().expect("stored label");
        assert!(stored_label.contains("$MOLTEN_VAULT_"));
        assert!(!stored_label.contains(sk_secret));

        let catalog = store.read_context_block_response("child-sess", &json!({ "limit": 4096 }));
        assert!(!catalog.is_error, "catalog error: {}", catalog.text);
        assert!(!catalog.text.contains(sk_secret));
        let catalog_json: Value = serde_json::from_str(&catalog.text).expect("valid catalog json");
        assert_eq!(catalog_json["blocks"][0]["bytes"], json!(disk_len));
        assert_eq!(catalog_json["blocks"][0]["label"], json!(stored_label));

        let mut offset = Some(0usize);
        let mut reassembled = String::new();
        let mut pages = 0usize;
        while let Some(off) = offset {
            let page = store.read_context_block_response(
                "child-sess",
                &json!({ "block_id": "cb-secret-large", "offset": off, "limit": 4096 }),
            );
            assert!(!page.is_error, "page error: {}", page.text);
            let pj: Value = serde_json::from_str(&page.text).expect("valid page json");
            assert_eq!(pj["offset"], json!(off));
            assert_eq!(pj["total_bytes"], json!(disk_len));
            assert_eq!(pj["label"], json!(stored_label));
            let chunk = pj["content"].as_str().expect("page content");
            for secret in [sk_secret, gh_secret, aws_secret.as_str()] {
                assert!(!chunk.contains(secret), "page leaked plaintext credential");
            }
            reassembled.push_str(chunk);
            offset = pj["next_offset"].as_u64().map(|n| n as usize);
            pages += 1;
        }
        assert!(pages > 1);
        assert_eq!(reassembled, disk_text);

        let mut child_payload = json!({ "content": reassembled, "label": stored_label });
        assert_eq!(
            vault.rehydrate_outbound_json("child-sess", &mut child_payload),
            0
        );
        assert_eq!(child_payload["content"], json!(disk_text));
        assert_eq!(child_payload["label"], json!(stored_label));

        let mut parent_payload = json!({ "content": disk_text, "label": stored_label });
        assert!(vault.rehydrate_outbound_json("parent-sess", &mut parent_payload) >= 4);
        assert_eq!(parent_payload["content"], json!(raw_body));
        assert_eq!(parent_payload["label"], json!(raw_label));
    }

    #[test]
    fn persist_context_blocks_with_vault_overwrites_plaintext_and_handles_scope_fallback_and_kept_reply()
     {
        let tmp = tempdir().expect("tempdir");
        let store = ContextStore::new(tmp.path(), None, None, None);
        let vault = SessionVaultStore::new();
        let sk_secret = "sk-testvault000000000002";
        let gh_secret = "ghp_testvault0000000000000002";
        let raw_body = format!("old {sk_secret} and {gh_secret}");
        let raw_label = format!("lbl {sk_secret}");
        let blk = sample_block(
            "cb-overwrite",
            "system-reminder",
            None,
            Some(&raw_label),
            &raw_body,
        );

        // Seed plaintext file via legacy method.
        store
            .persist_context_blocks("sess-ow", std::slice::from_ref(&blk), "rid-plain")
            .expect("seed plaintext block");
        let file_path = context_dir_for(tmp.path(), "sess-ow")
            .expect("ctx dir")
            .join("cb-overwrite.txt");
        assert_eq!(
            fs::read_to_string(&file_path).expect("read plaintext"),
            raw_body
        );

        // Whitespace-only vault scope falls back to session_id and overwrites plaintext on disk.
        let (wf_redacted, wb_redacted) = store
            .persist_context_blocks_with_vault(
                "sess-ow",
                std::slice::from_ref(&blk),
                "rid-redacted",
                Some(&vault),
                Some("   "),
            )
            .expect("overwrite with vault");
        let redacted_disk = fs::read_to_string(&file_path).expect("read redacted");
        assert_eq!(wf_redacted, 1);
        assert_eq!(wb_redacted, redacted_disk.len() as u64);
        assert!(redacted_disk.contains("$MOLTEN_VAULT_"));
        assert!(!redacted_disk.contains(sk_secret));
        assert!(!redacted_disk.contains(gh_secret));
        let rows = db_rows_for(tmp.path(), "sess-ow");
        assert_eq!(rows[0].2["bytes"], json!(redacted_disk.len()));
        assert!(
            !rows[0].2["label"]
                .as_str()
                .expect("label")
                .contains(sk_secret)
        );

        let mut restored = json!({
            "content": redacted_disk,
            "label": rows[0].2["label"].clone(),
        });
        assert!(vault.rehydrate_outbound_json("sess-ow", &mut restored) >= 3);
        assert_eq!(restored["content"], json!(raw_body));
        assert_eq!(restored["label"], json!(raw_label));

        // Re-persisting the same redacted block with vault_scope_session_id = None is a no-op.
        let meta_before = fs::metadata(&file_path).expect("meta before");
        let (wf_noop, wb_noop) = store
            .persist_context_blocks_with_vault("sess-ow", &[blk], "rid-noop", Some(&vault), None)
            .expect("idempotent vault persist");
        assert_eq!((wf_noop, wb_noop), (0, 0));
        let meta_after = fs::metadata(&file_path).expect("meta after");
        assert_eq!(
            meta_after.modified().expect("mtime after"),
            meta_before.modified().expect("mtime before")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(meta_after.ino(), meta_before.ino());
        }

        // write_kept_reply_with_vault redacts kept-reply.txt under the effective parent scope.
        let reply = format!("kept {sk_secret} {gh_secret}");
        assert!(store.write_kept_reply_with_vault(
            "sess-kr-child",
            &reply,
            Some(&vault),
            Some("sess-kr-parent"),
        ));
        let kept_disk = store
            .read_kept_reply("sess-kr-child")
            .expect("read redacted kept reply");
        assert!(kept_disk.contains("$MOLTEN_VAULT_"));
        assert!(!kept_disk.contains(sk_secret));
        assert!(!kept_disk.contains(gh_secret));
        let mut child_reply = json!({ "reply": kept_disk });
        assert_eq!(
            vault.rehydrate_outbound_json("sess-kr-child", &mut child_reply),
            0
        );
        let mut parent_reply = json!({ "reply": kept_disk });
        assert_eq!(
            vault.rehydrate_outbound_json("sess-kr-parent", &mut parent_reply),
            2
        );
        assert_eq!(parent_reply["reply"], json!(reply));

        // Invalid session_id or block_id must not mint vault handles.
        let invalid_blk = sample_block("cb.bad", "system-reminder", None, None, &raw_body);
        assert!(
            store
                .persist_context_blocks_with_vault(
                    "../evil",
                    std::slice::from_ref(&invalid_blk),
                    "rid-x",
                    Some(&vault),
                    Some("unused-scope"),
                )
                .is_none()
        );
        assert_eq!(
            store.persist_context_blocks_with_vault(
                "sess-skip-vault",
                &[invalid_blk],
                "rid-skip",
                Some(&vault),
                Some("unused-scope"),
            ),
            Some((0, 0))
        );
        assert!(vault.status_snapshot("unused-scope").is_empty());
    }
}
