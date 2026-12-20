use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::UNIX_EPOCH;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::history::ExtractedBlock;
use crate::session::BranchRecord;
use crate::spill::cap_json_string;
use crate::store::{now_ms, read_json, write_bytes_atomic_0600, write_json_atomic};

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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ContextIndexFile {
    blocks: Vec<ContextIndexEntry>,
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

    pub fn write_kept_reply(&self, session_id: &str, text: &str) -> bool {
        let Some(path) = kept_reply_path_for(&self.dir, session_id) else {
            return false;
        };
        if write_bytes_atomic_0600(&path, text.as_bytes()).is_ok() {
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
        if let Some(ctx_dir) = context_dir_for(&self.dir, session_id) {
            let _ = fs::remove_dir_all(ctx_dir);
        }
    }

    pub fn persist_context_blocks(
        &self,
        session_id: &str,
        blocks: &[ExtractedBlock],
        rid: &str,
    ) -> Option<(usize, u64)> {
        if session_id.is_empty() || blocks.is_empty() {
            return None;
        }
        let ctx_dir = context_dir_for(&self.dir, session_id)?;
        let index_path = ctx_dir.join("index.json");
        let saved = read_json::<ContextIndexFile>(&index_path);
        let mut order: Vec<String> = Vec::new();
        let mut map: HashMap<String, ContextIndexEntry> = HashMap::new();
        if let Some(file) = saved {
            for item in file.blocks {
                if !item.block_id.is_empty() {
                    order.push(item.block_id.clone());
                    map.insert(item.block_id.clone(), item);
                }
            }
        }
        let mut index_changed = !index_path.exists();
        let now = now_ms();
        let mut written_files = 0usize;
        let mut written_bytes = 0u64;

        for blk in blocks {
            if blk.block_id.is_empty() || !BLOCK_ID_RE.is_match(&blk.block_id) {
                continue;
            }
            let file_path = ctx_dir.join(format!("{}.txt", blk.block_id));
            let bytes = blk.raw.len();
            if !file_path.exists() {
                if write_bytes_atomic_0600(&file_path, blk.raw.as_bytes()).is_err() {
                    return None;
                }
                written_files += 1;
                written_bytes += bytes as u64;
            }
            let prev = map.get(&blk.block_id);
            let next_rid = prev
                .map(|p| p.rid.as_str())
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
                blk.kind.clone()
            } else {
                prev.map(|p| p.kind.clone())
                    .unwrap_or_else(|| "system-reminder".to_string())
            };
            let next_scope = blk
                .scope
                .clone()
                .or_else(|| prev.and_then(|p| p.scope.clone()));
            let next_label = blk
                .label
                .clone()
                .or_else(|| prev.and_then(|p| p.label.clone()));
            let changed = match prev {
                None => true,
                Some(p) => {
                    p.rid != next_rid
                        || p.bytes != bytes
                        || p.kind != next_kind
                        || p.scope != next_scope
                        || p.label != next_label
                }
            };
            if changed {
                let extracted_at = prev.map(|p| p.extracted_at).unwrap_or(now);
                if !map.contains_key(&blk.block_id) {
                    order.push(blk.block_id.clone());
                }
                map.insert(
                    blk.block_id.clone(),
                    ContextIndexEntry {
                        block_id: blk.block_id.clone(),
                        kind: next_kind,
                        scope: next_scope,
                        label: next_label,
                        bytes,
                        rid: next_rid,
                        extracted_at,
                        file_path: file_path.to_string_lossy().to_string(),
                    },
                );
                index_changed = true;
            }
        }

        if index_changed {
            let ordered_blocks: Vec<ContextIndexEntry> =
                order.into_iter().filter_map(|id| map.remove(&id)).collect();
            let _ = write_json_atomic(
                &index_path,
                &ContextIndexFile {
                    blocks: ordered_blocks,
                },
            );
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
        let context_root = self.dir.join("context");
        let Ok(entries) = fs::read_dir(&context_root) else {
            return out;
        };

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

        let mut remaining = Vec::new();
        let mut total_bytes = 0u64;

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
                && (orphan_ttl == 0 || now.saturating_sub(newest_mtime) >= orphan_ttl as i64)
                && fs::remove_dir_all(&ctx_dir).is_ok()
            {
                out.removed += 1;
                out.orphans_removed += 1;
                out.bytes += dir_bytes;
                continue;
            }
            let last_active_ms =
                newest_mtime.max(branch_at_by_sid.get(&name).copied().unwrap_or(0));
            total_bytes += dir_bytes;
            remaining.push(DirInfo {
                name,
                path: ctx_dir,
                bytes: dir_bytes,
                last_active_ms,
                is_pinned,
                is_orphan,
            });
        }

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
                }
            }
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
            let saved = ctx_dir
                .as_ref()
                .and_then(|d| read_json::<ContextIndexFile>(&d.join("index.json")));
            let list = saved.map(|s| s.blocks).unwrap_or_default();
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

        let saved = read_json::<ContextIndexFile>(&ctx_dir.join("index.json"));
        let entry = saved.and_then(|s| s.blocks.into_iter().find(|x| x.block_id == block_id));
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
