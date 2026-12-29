use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use quick_xml::Reader;
use quick_xml::events::Event;
use regex::Regex;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::Notify;

use crate::history::ExtractedBlock;
use crate::spill::{
    PREVIEW_BYTES, SPILL_INLINE_MAX_BYTES, cap_json_string, fit_json_budget,
    is_non_background_tool, parse_background_handle, spill_from_file,
};
use crate::store::{StateDb, now_ms};

pub const DEFAULT_WAIT_MS: u64 = 15_000;
pub const MAX_WAIT_MS: u64 = 30_000;

const OPEN_ROOT_TAG: &[u8] = b"<task-notification";
const CLOSE_ROOT_TAG: &[u8] = b"</task-notification";

static TASKS_PATH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)[\\/]tasks[\\/]").expect("valid tasks path regex"));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TaskField {
    TaskId,
    AgentId,
    ToolUseId,
    OutputFile,
    Status,
    Summary,
}

impl TaskField {
    fn from_tag(name: &[u8]) -> Option<Self> {
        if name.eq_ignore_ascii_case(b"task-id") {
            Some(Self::TaskId)
        } else if name.eq_ignore_ascii_case(b"agent-id") {
            Some(Self::AgentId)
        } else if name.eq_ignore_ascii_case(b"tool-use-id") {
            Some(Self::ToolUseId)
        } else if name.eq_ignore_ascii_case(b"output-file") {
            Some(Self::OutputFile)
        } else if name.eq_ignore_ascii_case(b"status") {
            Some(Self::Status)
        } else if name.eq_ignore_ascii_case(b"summary") {
            Some(Self::Summary)
        } else {
            None
        }
    }
}

#[derive(Default)]
struct ParsedFields {
    task_id: Option<String>,
    agent_id: Option<String>,
    tool_call_id: Option<String>,
    output_file: Option<String>,
    status: Option<String>,
    summary: Option<String>,
}

impl ParsedFields {
    fn commit(&mut self, field: TaskField, buf: &mut String) {
        let value = buf.trim().to_string();
        buf.clear();
        let slot = match field {
            TaskField::TaskId => &mut self.task_id,
            TaskField::AgentId => &mut self.agent_id,
            TaskField::ToolUseId => &mut self.tool_call_id,
            TaskField::OutputFile => &mut self.output_file,
            TaskField::Status => &mut self.status,
            TaskField::Summary => &mut self.summary,
        };
        if slot.is_none() {
            *slot = Some(value);
        }
    }
}

fn find_open_tag_end(bytes: &[u8], from: usize) -> Option<usize> {
    let mut quote: Option<u8> = None;
    for (offset, &b) in bytes[from..].iter().enumerate() {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None if b == b'"' || b == b'\'' => quote = Some(b),
            None if b == b'>' => return Some(from + offset),
            None => {}
        }
    }
    None
}

fn find_close_tag_end(bytes: &[u8], from: usize) -> Option<usize> {
    let mut cursor = from;
    let mut depth = 1usize;
    while cursor < bytes.len() {
        let rel = bytes[cursor..].iter().position(|&b| b == b'<')?;
        let pos = cursor + rel;
        if bytes[pos..].starts_with(b"<![CDATA[") {
            let cdata_start = pos + 9;
            if let Some(cdata_end_rel) = bytes[cdata_start..].windows(3).position(|w| w == b"]]>") {
                cursor = cdata_start + cdata_end_rel + 3;
                continue;
            }
            cursor = pos + 1;
            continue;
        }
        if bytes[pos..].starts_with(b"<!--") {
            let comment_start = pos + 4;
            if let Some(comment_end_rel) =
                bytes[comment_start..].windows(3).position(|w| w == b"-->")
            {
                cursor = comment_start + comment_end_rel + 3;
                continue;
            }
            cursor = pos + 1;
            continue;
        }
        if bytes[pos..]
            .get(..CLOSE_ROOT_TAG.len())
            .is_some_and(|w| w.eq_ignore_ascii_case(CLOSE_ROOT_TAG))
        {
            let mut end = pos + CLOSE_ROOT_TAG.len();
            while let Some(&b) = bytes.get(end) {
                if b.is_ascii_whitespace() {
                    end += 1;
                } else {
                    break;
                }
            }
            if bytes.get(end) == Some(&b'>') {
                depth -= 1;
                if depth == 0 {
                    return Some(end + 1);
                }
                cursor = end + 1;
                continue;
            }
            cursor = pos + CLOSE_ROOT_TAG.len();
            continue;
        }
        if bytes[pos..]
            .get(..OPEN_ROOT_TAG.len())
            .is_some_and(|w| w.eq_ignore_ascii_case(OPEN_ROOT_TAG))
            && let Some(&next) = bytes.get(pos + OPEN_ROOT_TAG.len())
            && matches!(next, b'>' | b'/' | b' ' | b'\t' | b'\r' | b'\n')
        {
            let after_name = pos + OPEN_ROOT_TAG.len();
            let open_end = find_open_tag_end(bytes, after_name)?;
            if bytes[after_name..open_end]
                .iter()
                .rev()
                .find(|b| !b.is_ascii_whitespace())
                != Some(&b'/')
            {
                depth += 1;
            }
            cursor = open_end + 1;
            continue;
        }
        if let Some(&next) = bytes.get(pos + 1)
            && (next.is_ascii_alphabetic() || next == b'_')
            && let Some(open_end) = find_open_tag_end(bytes, pos + 1)
        {
            cursor = open_end + 1;
            continue;
        }
        cursor = pos + 1;
    }
    None
}

fn find_task_notification_window(raw_xml: &str) -> Option<&str> {
    let bytes = raw_xml.as_bytes();
    let mut search_from = 0usize;
    while search_from < bytes.len() {
        let rel = bytes[search_from..]
            .windows(OPEN_ROOT_TAG.len())
            .position(|w| w.eq_ignore_ascii_case(OPEN_ROOT_TAG))?;
        let start = search_from + rel;
        let after_name = start + OPEN_ROOT_TAG.len();
        let next = bytes.get(after_name).copied()?;
        if !matches!(next, b'>' | b' ' | b'\t' | b'\r' | b'\n') {
            search_from = after_name;
            continue;
        }
        let open_end = find_open_tag_end(bytes, after_name)?;
        let content_start = open_end + 1;
        if bytes[after_name..open_end]
            .iter()
            .rev()
            .find(|b| !b.is_ascii_whitespace())
            == Some(&b'/')
        {
            search_from = content_start;
            continue;
        }
        let close_end = find_close_tag_end(bytes, content_start)?;
        return raw_xml.get(start..close_end);
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedTaskNotification {
    pub task_id: String,
    pub agent_id: Option<String>,
    pub tool_call_id: Option<String>,
    pub output_file: Option<String>,
    pub status: String,
    pub summary: String,
}

pub fn parse_task_notification(raw_xml: &str) -> Option<ParsedTaskNotification> {
    let window = find_task_notification_window(raw_xml)?;
    let mut reader = Reader::from_str(window);
    reader.config_mut().check_end_names = false;
    reader.config_mut().allow_unmatched_ends = true;

    let mut fields = ParsedFields::default();
    let mut stack: Vec<Vec<u8>> = Vec::new();
    let mut active_field: Option<TaskField> = None;
    let mut active_buf = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name_lower = e.name().as_ref().to_ascii_lowercase();
                if stack.is_empty() {
                    if name_lower == b"task-notification" {
                        stack.push(name_lower);
                    }
                    continue;
                }
                if stack.len() == 1
                    && let Some(field) = TaskField::from_tag(&name_lower)
                {
                    active_field = Some(field);
                    active_buf.clear();
                }
                stack.push(name_lower);
            }
            Ok(Event::Text(e)) => {
                if active_field.is_some() {
                    match e.unescape() {
                        Ok(text) => active_buf.push_str(&text),
                        Err(_) => active_buf.push_str(&String::from_utf8_lossy(&e)),
                    }
                }
            }
            Ok(Event::CData(e)) => {
                if active_field.is_some() {
                    active_buf.push_str(&String::from_utf8_lossy(&e));
                }
            }
            Ok(Event::End(e)) => {
                let name_lower = e.name().as_ref().to_ascii_lowercase();
                if let Some(pos) = stack.iter().rposition(|open| open == &name_lower) {
                    if pos == 0 {
                        if let Some(field) = active_field.take() {
                            fields.commit(field, &mut active_buf);
                        }
                        break;
                    }
                    if pos == 1
                        && let Some(field) = active_field.take()
                    {
                        fields.commit(field, &mut active_buf);
                    }
                    stack.truncate(pos);
                }
            }
            Ok(Event::Eof) | Err(_) => {
                if let Some(field) = active_field.take() {
                    fields.commit(field, &mut active_buf);
                }
                break;
            }
            Ok(_) => {}
        }
    }

    let mut task_id = fields.task_id.unwrap_or_default();
    let agent_id = fields.agent_id.filter(|s| !s.is_empty());
    let tool_call_id = fields.tool_call_id.filter(|s| !s.is_empty());
    let output_file = fields.output_file.filter(|s| !s.is_empty());
    let raw_status = fields.status.unwrap_or_default().to_ascii_lowercase();
    let summary = fields.summary.unwrap_or_default();

    if task_id.is_empty()
        && let Some(out) = output_file.as_deref()
        && let Some(base) = Path::new(out).file_name().and_then(|s| s.to_str())
    {
        task_id = base
            .strip_suffix(".output")
            .or_else(|| base.strip_suffix(".OUTPUT"))
            .unwrap_or(base)
            .to_string();
    }
    if task_id.is_empty() && agent_id.is_none() && tool_call_id.is_none() && output_file.is_none() {
        return None;
    }
    let resolved_id = if !task_id.is_empty() {
        task_id
    } else if let Some(a) = &agent_id {
        a.clone()
    } else {
        tool_call_id.clone()?
    };
    Some(ParsedTaskNotification {
        task_id: resolved_id,
        agent_id,
        tool_call_id,
        output_file,
        status: if raw_status.is_empty() {
            "completed".to_string()
        } else {
            raw_status
        },
        summary,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRecord {
    pub task_id: String,
    pub agent_id: Option<String>,
    pub tool_call_id: Option<String>,
    pub session_id: Option<String>,
    pub output_file: Option<String>,
    pub kind: String,
    pub status: String,
    pub summary: String,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale_after_restart: bool,
}

#[derive(Debug, Clone)]
pub struct TaskQueryOutcome {
    pub text: String,
    pub is_error: bool,
}

#[derive(Debug, Clone, Default)]
pub struct TaskPruneStats {
    pub removed: usize,
    pub remaining: usize,
}

#[derive(Debug)]
pub struct TaskLedger {
    db: Arc<StateDb>,
    tasks: Mutex<HashMap<String, TaskRecord>>,
    notify: Notify,
}

impl TaskLedger {
    pub fn new(dir: &Path) -> Self {
        let db = StateDb::open(dir)
            .unwrap_or_else(|e| panic!("failed to open state.db in {}: {e}", dir.display()));
        let map = Self::load_from_db(&db);
        Self {
            db,
            tasks: Mutex::new(map),
            notify: Notify::new(),
        }
    }

    fn load_from_db(db: &StateDb) -> HashMap<String, TaskRecord> {
        let mut map = HashMap::new();
        let rows = db.with_conn(|conn| {
            let mut stmt = conn.prepare("SELECT record_json FROM tasks")?;
            let mapped = stmt.query_map([], |row| row.get::<_, String>(0))?;
            mapped.collect::<rusqlite::Result<Vec<String>>>()
        });
        match rows {
            Ok(records) => {
                for raw in records {
                    let Ok(mut rec) = serde_json::from_str::<TaskRecord>(&raw) else {
                        continue;
                    };
                    if rec.task_id.is_empty() {
                        continue;
                    }
                    if rec.status == "running" {
                        rec.stale_after_restart = true;
                    }
                    map.insert(rec.task_id.clone(), rec);
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed to load tasks from state.db");
            }
        }
        map
    }

    fn persist_upsert(&self, rec: &TaskRecord) -> bool {
        let Ok(record_json) = serde_json::to_string(rec) else {
            return false;
        };
        let res = self.db.with_tx(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO tasks \
                 (task_id, agent_id, tool_call_id, session_id, status, updated_at, record_json) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    rec.task_id,
                    rec.agent_id,
                    rec.tool_call_id,
                    rec.session_id,
                    rec.status,
                    rec.updated_at,
                    record_json,
                ],
            )?;
            Ok(())
        });
        if let Err(err) = res {
            tracing::warn!(error = %err, task_id = %rec.task_id, "failed to persist task record to state.db");
            return false;
        }
        true
    }

    fn persist_delete_ids(&self, ids: &[String]) -> bool {
        if ids.is_empty() {
            return true;
        }
        let res = self.db.with_tx(|tx| {
            let mut stmt = tx.prepare("DELETE FROM tasks WHERE task_id = ?1")?;
            for id in ids {
                stmt.execute(params![id])?;
            }
            Ok(())
        });
        if let Err(err) = res {
            tracing::warn!(error = %err, count = ids.len(), "failed to delete pruned tasks from state.db");
            return false;
        }
        true
    }

    fn find_in_map(map: &HashMap<String, TaskRecord>, key: &str) -> Option<TaskRecord> {
        let q = key.trim();
        if q.is_empty() {
            return None;
        }
        if let Some(rec) = map.get(q) {
            return Some(rec.clone());
        }
        map.values()
            .find(|r| r.agent_id.as_deref() == Some(q) || r.tool_call_id.as_deref() == Some(q))
            .cloned()
    }

    pub fn find(&self, key: &str) -> Option<TaskRecord> {
        let guard = self.tasks.lock().ok()?;
        Self::find_in_map(&guard, key)
    }

    pub fn register_handle(
        &self,
        raw_text: &str,
        tool_call_id: Option<&str>,
        session_id: Option<&str>,
        tool_name: &str,
    ) -> Option<TaskRecord> {
        if is_non_background_tool(tool_name) {
            return None;
        }
        let bg = parse_background_handle(raw_text)?;
        if bg.task_id.is_empty() {
            return None;
        }
        let mut guard = self.tasks.lock().ok()?;
        let existing = Self::find_in_map(&guard, &bg.task_id)
            .or_else(|| tool_call_id.and_then(|tc| Self::find_in_map(&guard, tc)))
            .or_else(|| {
                bg.agent_id
                    .as_deref()
                    .and_then(|aid| Self::find_in_map(&guard, aid))
            });
        let now = now_ms();
        let keep_terminal = existing
            .as_ref()
            .is_some_and(|e| e.status != "running" && !e.stale_after_restart);
        let task_id = existing
            .as_ref()
            .map(|e| e.task_id.clone())
            .unwrap_or_else(|| bg.task_id.clone());
        let rec = TaskRecord {
            task_id: task_id.clone(),
            agent_id: bg
                .agent_id
                .or_else(|| existing.as_ref().and_then(|e| e.agent_id.clone())),
            tool_call_id: tool_call_id
                .map(ToOwned::to_owned)
                .or_else(|| existing.as_ref().and_then(|e| e.tool_call_id.clone())),
            session_id: session_id
                .map(ToOwned::to_owned)
                .or_else(|| existing.as_ref().and_then(|e| e.session_id.clone())),
            output_file: bg
                .output_file
                .or_else(|| existing.as_ref().and_then(|e| e.output_file.clone())),
            kind: if !bg.kind.is_empty() {
                bg.kind
            } else {
                existing
                    .as_ref()
                    .map(|e| e.kind.clone())
                    .unwrap_or_else(|| "bash".to_string())
            },
            status: if keep_terminal {
                existing.as_ref().unwrap().status.clone()
            } else {
                "running".to_string()
            },
            summary: existing
                .as_ref()
                .map(|e| e.summary.clone())
                .unwrap_or_default(),
            created_at: existing.as_ref().map(|e| e.created_at).unwrap_or(now),
            updated_at: now,
            stale_after_restart: false,
        };
        if !self.persist_upsert(&rec) {
            return None;
        }
        guard.insert(task_id, rec.clone());
        Some(rec)
    }

    pub fn apply_notification(
        &self,
        raw_xml: &str,
        session_id: Option<&str>,
    ) -> Option<TaskRecord> {
        let parsed = parse_task_notification(raw_xml)?;
        let mut guard = self.tasks.lock().ok()?;
        let existing = Self::find_in_map(&guard, &parsed.task_id)
            .or_else(|| {
                parsed
                    .agent_id
                    .as_deref()
                    .and_then(|a| Self::find_in_map(&guard, a))
            })
            .or_else(|| {
                parsed
                    .tool_call_id
                    .as_deref()
                    .and_then(|t| Self::find_in_map(&guard, t))
            });
        let task_id = existing
            .as_ref()
            .map(|e| e.task_id.clone())
            .unwrap_or_else(|| parsed.task_id.clone());
        if task_id.is_empty() {
            return None;
        }
        if let Some(ex) = &existing
            && !ex.stale_after_restart
            && ex.status == parsed.status
            && ex.summary == parsed.summary
            && (parsed.agent_id.is_none() || ex.agent_id == parsed.agent_id)
            && (parsed.output_file.is_none() || ex.output_file == parsed.output_file)
        {
            if ex.session_id.is_none()
                && let Some(sid) = session_id
            {
                let mut updated = ex.clone();
                updated.session_id = Some(sid.to_string());
                if !self.persist_upsert(&updated) {
                    return None;
                }
                guard.insert(task_id, updated.clone());
                return Some(updated);
            }
            return Some(ex.clone());
        }

        let now = now_ms();
        let kind = existing
            .as_ref()
            .map(|e| e.kind.clone())
            .unwrap_or_else(|| {
                if parsed.agent_id.is_some()
                    || parsed
                        .output_file
                        .as_deref()
                        .is_some_and(|p| TASKS_PATH_RE.is_match(p))
                {
                    "agent".to_string()
                } else {
                    "bash".to_string()
                }
            });
        let rec = TaskRecord {
            task_id: task_id.clone(),
            agent_id: existing
                .as_ref()
                .and_then(|e| e.agent_id.clone())
                .or(parsed.agent_id),
            tool_call_id: existing
                .as_ref()
                .and_then(|e| e.tool_call_id.clone())
                .or(parsed.tool_call_id),
            session_id: existing
                .as_ref()
                .and_then(|e| e.session_id.clone())
                .or_else(|| session_id.map(ToOwned::to_owned)),
            output_file: parsed
                .output_file
                .or_else(|| existing.as_ref().and_then(|e| e.output_file.clone())),
            kind,
            status: parsed.status,
            summary: parsed.summary,
            created_at: existing.as_ref().map(|e| e.created_at).unwrap_or(now),
            updated_at: now,
            stale_after_restart: false,
        };
        if !self.persist_upsert(&rec) {
            return None;
        }
        guard.insert(task_id, rec.clone());
        drop(guard);
        self.notify.notify_waiters();
        Some(rec)
    }

    pub fn ingest_blocks(&self, blocks: &[ExtractedBlock], session_id: Option<&str>) {
        for blk in blocks {
            if blk.kind == "task-notice" && !blk.raw.is_empty() {
                self.apply_notification(&blk.raw, session_id);
            }
        }
    }

    pub async fn wait_for_terminal(&self, key: &str, wait_ms: Option<u64>) -> Option<TaskRecord> {
        let q = key.trim();
        let ms = wait_ms
            .map(|v| v.min(MAX_WAIT_MS))
            .unwrap_or(DEFAULT_WAIT_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
        loop {
            let notified = self.notify.notified();
            if let Some(rec) = self.find(q)
                && rec.status != "running"
            {
                return Some(rec);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return self.find(q);
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.find(q);
            }
        }
    }

    pub async fn query(
        &self,
        task_id_arg: &str,
        wait: bool,
        wait_ms: Option<u64>,
    ) -> TaskQueryOutcome {
        let key = task_id_arg.trim();
        let Some(mut rec) = self.find(key) else {
            return TaskQueryOutcome {
                text: json!({
                    "status": "unknown",
                    "task_id": cap_json_string(key, 1024),
                    "reason": "not_registered"
                })
                .to_string(),
                is_error: false,
            };
        };

        if rec.stale_after_restart {
            let info = rec
                .output_file
                .as_deref()
                .map(|p| spill_from_file(p, false, PREVIEW_BYTES));
            if let Some(inf) = info.filter(|i| i.exists) {
                let text = fit_json_budget(
                    |head, tail| {
                        json!({
                            "status": "unknown",
                            "task_id": rec.task_id,
                            "agent_id": rec.agent_id,
                            "tool_call_id": rec.tool_call_id,
                            "kind": rec.kind,
                            "reason": "bridge_restarted_without_notice",
                            "output_file": rec.output_file,
                            "bytes": inf.bytes,
                            "head": head,
                            "tail": tail,
                            "output_file_missing": false,
                        })
                    },
                    &inf.head,
                    &inf.tail,
                    SPILL_INLINE_MAX_BYTES,
                );
                return TaskQueryOutcome {
                    text,
                    is_error: false,
                };
            }
            let text = fit_json_budget(
                |_, _| {
                    json!({
                        "status": "unknown",
                        "task_id": rec.task_id,
                        "agent_id": rec.agent_id,
                        "tool_call_id": rec.tool_call_id,
                        "kind": rec.kind,
                        "reason": "bridge_restarted_without_notice",
                        "output_file": rec.output_file,
                        "output_file_missing": true,
                    })
                },
                "",
                "",
                SPILL_INLINE_MAX_BYTES,
            );
            return TaskQueryOutcome {
                text,
                is_error: false,
            };
        }

        if rec.status == "running"
            && wait
            && let Some(updated) = self.wait_for_terminal(key, wait_ms).await
        {
            rec = updated;
        }

        if rec.status == "running" {
            let info = rec
                .output_file
                .as_deref()
                .map(|p| spill_from_file(p, false, PREVIEW_BYTES));
            let hint = if wait {
                "Task is still running; harness task notifications arrive on the next harness request/tool round, not while this turn stays blocked. Do not call task_result(wait=true) repeatedly in a loop—inspect output_file via the harness read tool, proceed with other work, or finish this turn so the harness can deliver the completion notification."
            } else {
                "Task is still running; harness completion notifications arrive on a later harness request/tool round. Inspect output_file via the harness read tool if needed, or continue/finish this turn rather than polling in a loop."
            };
            let (head_src, tail_src) = info
                .as_ref()
                .filter(|i| i.exists)
                .map(|i| (i.head.as_str(), i.tail.as_str()))
                .unwrap_or(("", ""));
            let text = fit_json_budget(
                |head, tail| {
                    let mut m = Map::new();
                    m.insert("status".into(), json!("running"));
                    m.insert("task_id".into(), json!(rec.task_id));
                    m.insert("agent_id".into(), json!(rec.agent_id));
                    m.insert("tool_call_id".into(), json!(rec.tool_call_id));
                    m.insert("kind".into(), json!(rec.kind));
                    m.insert("output_file".into(), json!(rec.output_file));
                    if let Some(inf) = info.as_ref().filter(|i| i.exists) {
                        m.insert("bytes".into(), json!(inf.bytes));
                        m.insert("head".into(), json!(head));
                        m.insert("tail".into(), json!(tail));
                        m.insert("output_file_missing".into(), json!(false));
                    } else {
                        m.insert("output_file_missing".into(), json!(true));
                    }
                    m.insert("hint".into(), json!(hint));
                    Value::Object(m)
                },
                head_src,
                tail_src,
                SPILL_INLINE_MAX_BYTES,
            );
            return TaskQueryOutcome {
                text,
                is_error: false,
            };
        }

        let info = rec
            .output_file
            .as_deref()
            .map(|p| spill_from_file(p, true, PREVIEW_BYTES));
        let safe_summary = cap_json_string(&rec.summary, 2400);
        let (head_src, tail_src) = info
            .as_ref()
            .filter(|i| i.exists)
            .map(|i| (i.head.as_str(), i.tail.as_str()))
            .unwrap_or(("", ""));
        let text = fit_json_budget(
            |head, tail| {
                let mut m = Map::new();
                m.insert("status".into(), json!(rec.status));
                m.insert("task_id".into(), json!(rec.task_id));
                m.insert("agent_id".into(), json!(rec.agent_id));
                m.insert("tool_call_id".into(), json!(rec.tool_call_id));
                m.insert("kind".into(), json!(rec.kind));
                m.insert("summary".into(), json!(safe_summary));
                m.insert("output_file".into(), json!(rec.output_file));
                if let Some(inf) = info.as_ref().filter(|i| i.exists) {
                    m.insert("bytes".into(), json!(inf.bytes));
                    m.insert("head".into(), json!(head));
                    m.insert("tail".into(), json!(tail));
                    m.insert("output_file_missing".into(), json!(false));
                } else {
                    m.insert("output_file_missing".into(), json!(true));
                    let err_msg = info
                        .as_ref()
                        .and_then(|i| i.error.as_deref())
                        .unwrap_or("output_file_missing");
                    m.insert("output_error".into(), json!(err_msg));
                }
                Value::Object(m)
            },
            head_src,
            tail_src,
            SPILL_INLINE_MAX_BYTES,
        );
        TaskQueryOutcome {
            text,
            is_error: false,
        }
    }

    pub fn prune(
        &self,
        max_age_ms: Option<u64>,
        max_entries: Option<usize>,
        now: i64,
    ) -> TaskPruneStats {
        let Ok(mut guard) = self.tasks.lock() else {
            return TaskPruneStats::default();
        };
        let is_prunable = |rec: &TaskRecord| rec.status != "running" || rec.stale_after_restart;
        let mut removed_ids: Vec<String> = Vec::new();
        let mut removed_set: HashSet<String> = HashSet::new();

        if let Some(ttl) = max_age_ms {
            for (id, rec) in guard.iter() {
                if !is_prunable(rec) {
                    continue;
                }
                let ts = if rec.updated_at > 0 {
                    rec.updated_at
                } else {
                    rec.created_at
                };
                if ttl == 0 || now.saturating_sub(ts) >= ttl as i64 {
                    removed_set.insert(id.clone());
                    removed_ids.push(id.clone());
                }
            }
        }

        if let Some(cap) = max_entries
            && guard.len().saturating_sub(removed_ids.len()) > cap
        {
            let mut candidates: Vec<(String, i64)> = guard
                .iter()
                .filter(|(id, rec)| is_prunable(rec) && !removed_set.contains(id.as_str()))
                .map(|(id, rec)| {
                    let ts = if rec.updated_at > 0 {
                        rec.updated_at
                    } else {
                        rec.created_at
                    };
                    (id.clone(), ts)
                })
                .collect();
            candidates.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            for (id, _) in candidates {
                if guard.len().saturating_sub(removed_ids.len()) <= cap {
                    break;
                }
                removed_set.insert(id.clone());
                removed_ids.push(id);
            }
        }

        if !removed_ids.is_empty() && !self.persist_delete_ids(&removed_ids) {
            return TaskPruneStats {
                removed: 0,
                remaining: guard.len(),
            };
        }

        for id in &removed_ids {
            guard.remove(id);
        }
        TaskPruneStats {
            removed: removed_ids.len(),
            remaining: guard.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::STATE_DB_FILENAME;
    use tempfile::tempdir;

    #[test]
    fn parse_task_notification_handles_standard_mixed_case_entities_cdata_and_wrapping() {
        let std_xml = "<task-notification><task-id>task_42</task-id><agent-id>ag_7</agent-id><tool-use-id>tu_9</tool-use-id><output-file>/tmp/t42.output</output-file><status>completed</status><summary>Build green</summary></task-notification>";
        let parsed = parse_task_notification(std_xml).expect("parse standard");
        assert_eq!(parsed.task_id, "task_42");
        assert_eq!(parsed.agent_id.as_deref(), Some("ag_7"));
        assert_eq!(parsed.tool_call_id.as_deref(), Some("tu_9"));
        assert_eq!(parsed.output_file.as_deref(), Some("/tmp/t42.output"));
        assert_eq!(parsed.status, "completed");
        assert_eq!(parsed.summary, "Build green");

        let wrapped = "prefix [task-notification block=tn-7f2b5b15870c] \
<TASK-NOTIFICATION attr=\"a>b\">\
<Task-Id>  mixed_1  </Task-Id>\
<Status>FAILED</Status>\
<Summary>&lt;tag&gt; &amp; &quot;quoted&quot; &#x27;ok&#x27; &#65;</Summary>\
</TASK-NOTIFICATION> trailing";
        let mixed = parse_task_notification(wrapped).expect("parse wrapped mixed-case");
        assert_eq!(mixed.task_id, "mixed_1");
        assert_eq!(mixed.status, "failed");
        assert_eq!(mixed.summary, "<tag> & \"quoted\" 'ok' A");

        let cdata_xml = "<task-notification><task-id>cd_1</task-id><summary><![CDATA[raw <xml> & </task-notification> text]]></summary></task-notification>";
        let cdata = parse_task_notification(cdata_xml).expect("parse cdata");
        assert_eq!(cdata.task_id, "cd_1");
        assert_eq!(cdata.status, "completed");
        assert_eq!(cdata.summary, "raw <xml> & </task-notification> text");

        let raw_amp = "<task-notification><task-id>amp_1</task-id><summary>alpha & beta</summary></task-notification>";
        let amp = parse_task_notification(raw_amp).expect("parse unescaped ampersand");
        assert_eq!(amp.summary, "alpha & beta");

        let nested = "<task-notification>\
<result><task-id>nested_bad</task-id><tool-use-id>nested_tu</tool-use-id><summary>ignored</summary></result>\
<task-id>top_ok</task-id>\
<summary>before <b>bold</b></bogus> after</summary>\
</task-notification>";
        let clean = parse_task_notification(nested).expect("parse nested");
        assert_eq!(clean.task_id, "top_ok");
        assert_eq!(clean.tool_call_id, None);
        assert_eq!(clean.summary, "before bold after");
    }

    #[test]
    fn parse_task_notification_derives_task_id_and_rejects_invalid_inputs() {
        let from_out = "<task-notification><output-file>/tmp/tasks/job_77.output</output-file><status></status></task-notification>";
        let parsed = parse_task_notification(from_out).expect("derive task id from output-file");
        assert_eq!(parsed.task_id, "job_77");
        assert_eq!(parsed.status, "completed");

        let from_out_upper = "<task-notification><output-file>/tmp/tasks/JOB_88.OUTPUT</output-file></task-notification>";
        let parsed_upper = parse_task_notification(from_out_upper).expect("derive upper suffix");
        assert_eq!(parsed_upper.task_id, "JOB_88");

        let from_agent = "<task-notification><agent-id>ag_only</agent-id></task-notification>";
        assert_eq!(
            parse_task_notification(from_agent)
                .expect("fallback agent id")
                .task_id,
            "ag_only"
        );

        let from_tool = "<task-notification><tool-use-id>tu_only</tool-use-id></task-notification>";
        assert_eq!(
            parse_task_notification(from_tool)
                .expect("fallback tool call id")
                .task_id,
            "tu_only"
        );

        // Negative anchors: missing IDs, non-XML pointer, unclosed, wrong tag, self-closing, nested-only.
        assert!(parse_task_notification("").is_none());
        assert!(parse_task_notification("[task-notification block=tn-7f2b5b15870c]").is_none());
        assert!(
            parse_task_notification("<task-notification><status>completed</status><summary>no id</summary></task-notification>")
                .is_none()
        );
        assert!(
            parse_task_notification("<task-notification><task-id>unclosed</task-id>").is_none()
        );
        assert!(
            parse_task_notification(
                "<task-notification-extra><task-id>x</task-id></task-notification-extra>"
            )
            .is_none()
        );
        assert!(parse_task_notification("<task-notification/>").is_none());
        assert!(
            parse_task_notification(
                "<task-notification><result><task-id>nested_only</task-id></result></task-notification>"
            )
            .is_none()
        );
    }

    #[test]
    fn task_ledger_persists_to_state_db_recovers_stale_and_prunes_without_tasks_json() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let ledger = TaskLedger::new(dir);

        let registered = ledger
            .register_handle(
                "Command running in background with ID: task_run_1. Output is being written to: /tmp/task_run_1.output",
                Some("call_run_1"),
                Some("sess_a"),
                "Bash",
            )
            .expect("register running handle");
        assert_eq!(registered.task_id, "task_run_1");
        assert_eq!(registered.status, "running");

        let done = ledger
            .apply_notification(
                "<task-notification><task-id>task_done_1</task-id><agent-id>ag_done_1</agent-id><tool-use-id>call_done_1</tool-use-id><status>completed</status><summary><![CDATA[ok <x> & y]]></summary></task-notification>",
                None,
            )
            .expect("apply done notification");
        assert_eq!(done.summary, "ok <x> & y");
        assert_eq!(done.session_id, None);

        // Idempotent replay with a session_id must backfill both memory and SQLite.
        let backfilled = ledger
            .apply_notification(
                "<task-notification><task-id>task_done_1</task-id><agent-id>ag_done_1</agent-id><tool-use-id>call_done_1</tool-use-id><status>completed</status><summary>ok &lt;x&gt; &amp; y</summary></task-notification>",
                Some("sess_b"),
            )
            .expect("backfill session_id");
        assert_eq!(backfilled.session_id.as_deref(), Some("sess_b"));

        let old_done = ledger
            .apply_notification(
                "<task-notification><task-id>task_old_1</task-id><status>failed</status><summary>old fail</summary></task-notification>",
                Some("sess_c"),
            )
            .expect("apply old notification");
        assert_eq!(old_done.status, "failed");

        assert!(dir.join(STATE_DB_FILENAME).is_file());
        assert!(!dir.join("tasks.json").exists());

        let db = StateDb::open(dir).expect("open state db");
        let rows: Vec<(String, Option<String>, Option<String>, Option<String>, String)> = db
            .with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT task_id, agent_id, tool_call_id, session_id, status FROM tasks ORDER BY task_id ASC",
                )?;
                let mapped = stmt.query_map([], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                })?;
                mapped.collect::<rusqlite::Result<Vec<_>>>()
            })
            .expect("query tasks rows");
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0],
            (
                "task_done_1".to_string(),
                Some("ag_done_1".to_string()),
                Some("call_done_1".to_string()),
                Some("sess_b".to_string()),
                "completed".to_string(),
            )
        );
        assert_eq!(rows[1].0, "task_old_1");
        assert_eq!(rows[1].4, "failed");
        assert_eq!(rows[2].0, "task_run_1");
        assert_eq!(rows[2].4, "running");

        // Age task_old_1 directly in DB to verify TTL prune against persisted timestamps.
        let future_now = done.updated_at.saturating_add(10_000);
        drop(ledger);

        let reopened = TaskLedger::new(dir);
        let recovered_run = reopened.find("task_run_1").expect("recover running task");
        assert_eq!(recovered_run.status, "running");
        assert!(recovered_run.stale_after_restart);

        let recovered_done = reopened
            .find("ag_done_1")
            .expect("recover done by agent id");
        assert_eq!(recovered_done.status, "completed");
        assert!(!recovered_done.stale_after_restart);
        assert_eq!(recovered_done.summary, "ok <x> & y");
        assert_eq!(recovered_done.session_id.as_deref(), Some("sess_b"));

        // Prune everything at TTL=5000 relative to future_now (all three are prunable: two terminal + one stale).
        let stats_cap = reopened.prune(None, Some(1), future_now);
        assert_eq!(stats_cap.removed, 2);
        assert_eq!(stats_cap.remaining, 1);

        let db_count_after_cap: i64 = db
            .with_conn(|conn| conn.query_row("SELECT COUNT(*) FROM tasks", [], |row| row.get(0)))
            .expect("count tasks after cap prune");
        assert_eq!(db_count_after_cap, 1);

        let stats_ttl = reopened.prune(Some(5_000), None, future_now);
        assert_eq!(stats_ttl.removed, 1);
        assert_eq!(stats_ttl.remaining, 0);

        let db_count_after_ttl: i64 = db
            .with_conn(|conn| conn.query_row("SELECT COUNT(*) FROM tasks", [], |row| row.get(0)))
            .expect("count tasks after ttl prune");
        assert_eq!(db_count_after_ttl, 0);
        assert!(!dir.join("tasks.json").exists());
    }

    #[test]
    fn find_close_tag_end_respects_quotes_comments_cdata_and_nesting() {
        let dq = br#"<task-notification><meta attr="a > </task-notification> b"/><task-id>t1</task-id></task-notification>tail"#;
        let dq_open_end = find_open_tag_end(dq, OPEN_ROOT_TAG.len()).expect("dq open end");
        let dq_close = find_close_tag_end(dq, dq_open_end + 1).expect("dq close end");
        assert_eq!(&dq[..dq_close], &dq[..dq.len() - 4]);

        let sq = b"<task-notification><meta attr='a > </task-notification> b'>x</meta></task-notification>rest";
        let sq_open_end = find_open_tag_end(sq, OPEN_ROOT_TAG.len()).expect("sq open end");
        let sq_close = find_close_tag_end(sq, sq_open_end + 1).expect("sq close end");
        assert_eq!(&sq[..sq_close], &sq[..sq.len() - 4]);

        let comment = b"<task-notification><!-- </task-notification> --><task-id>t2</task-id></task-notification>end";
        let c_open_end = find_open_tag_end(comment, OPEN_ROOT_TAG.len()).expect("c open end");
        let c_close = find_close_tag_end(comment, c_open_end + 1).expect("c close end");
        assert_eq!(&comment[..c_close], &comment[..comment.len() - 3]);

        let cdata = b"<task-notification><![CDATA[ </task-notification> ]]></task-notification>z";
        let cd_open_end = find_open_tag_end(cdata, OPEN_ROOT_TAG.len()).expect("cd open end");
        let cd_close = find_close_tag_end(cdata, cd_open_end + 1).expect("cd close end");
        assert_eq!(&cdata[..cd_close], &cdata[..cdata.len() - 1]);

        let nested = br#"<task-notification><result><task-notification attr="x>y"><task-id>inner</task-id></task-notification><task-notification attr="</task-notification>"/></result><task-id>outer</task-id></task-notification>after"#;
        let n_open_end = find_open_tag_end(nested, OPEN_ROOT_TAG.len()).expect("n open end");
        let n_close = find_close_tag_end(nested, n_open_end + 1).expect("n close end");
        assert_eq!(&nested[..n_close], &nested[..nested.len() - 5]);

        let text_quotes = b"<task-notification><task-id>t3</task-id><summary>it's \"done\" when 1 < 2</summary></task-notification-extra></task-notification>ok";
        let tq_open_end = find_open_tag_end(text_quotes, OPEN_ROOT_TAG.len()).expect("tq open end");
        let tq_close = find_close_tag_end(text_quotes, tq_open_end + 1).expect("tq close end");
        assert_eq!(
            &text_quotes[..tq_close],
            &text_quotes[..text_quotes.len() - 2]
        );

        let unclosed_nested =
            b"<task-notification><task-notification><task-id>x</task-id></task-notification>";
        let un_open_end =
            find_open_tag_end(unclosed_nested, OPEN_ROOT_TAG.len()).expect("un open end");
        assert!(find_close_tag_end(unclosed_nested, un_open_end + 1).is_none());

        let outer_attr = r#"<task-notification attr="</task-notification>"><task-id>oa_1</task-id></task-notification>tail"#;
        let window = find_task_notification_window(outer_attr).expect("outer attr window");
        assert!(window.ends_with("<task-id>oa_1</task-id></task-notification>"));

        let us = br#"<task-notification><_m a="</task-notification>"/></task-notification>tail"#;
        let u_open = find_open_tag_end(us, OPEN_ROOT_TAG.len()).expect("u open end");
        let u_close = find_close_tag_end(us, u_open + 1).expect("u close end");
        assert_eq!(&us[..u_close], &us[..us.len() - 4]);
    }

    #[test]
    fn parse_task_notification_handles_unclosed_subtag_comments_empty_nested_and_malformed_xml() {
        // Unclosed child tag hitting root close tag must commit buffered text.
        let unclosed_sub =
            "<task-notification><task-id>u_1</task-id><summary>keep me</task-notification>";
        let parsed_unclosed = parse_task_notification(unclosed_sub).expect("parse unclosed subtag");
        assert_eq!(parsed_unclosed.task_id, "u_1");
        assert_eq!(parsed_unclosed.summary, "keep me");

        // Event::Empty and Event::Comment must be ignored without corrupting fields.
        let empty_and_comment = "<task-notification><task-id>ec_1</task-id><!-- note --><empty/><summary>alpha<!-- mid -->beta</summary></task-notification>";
        let parsed_ec =
            parse_task_notification(empty_and_comment).expect("parse empty and comment");
        assert_eq!(parsed_ec.task_id, "ec_1");
        assert_eq!(parsed_ec.summary, "alphabeta");

        // Quoted close tag inside child attribute must not truncate parsing.
        let quoted_attr = r#"<task-notification><meta attr="</task-notification>"/><task-id>q_1</task-id><summary>intact</summary></task-notification>"#;
        let parsed_q = parse_task_notification(quoted_attr).expect("parse quoted attr");
        assert_eq!(parsed_q.task_id, "q_1");
        assert_eq!(parsed_q.summary, "intact");

        // Nested <task-notification> must not terminate outer parsing prematurely.
        let nested_root = "<task-notification><result><task-notification><task-id>inner</task-id></task-notification></result><task-id>outer_1</task-id><summary>done</summary></task-notification>";
        let parsed_nested = parse_task_notification(nested_root).expect("parse nested root");
        assert_eq!(parsed_nested.task_id, "outer_1");
        assert_eq!(parsed_nested.summary, "done");

        // Malformed/truncated XML triggering Event::Eof or Event::Err must still commit active field.
        let unclosed_comment = "<task-notification><task-id>eof_1</task-id><summary>partial<!-- open</task-notification>";
        let parsed_eof = parse_task_notification(unclosed_comment).expect("parse unclosed comment");
        assert_eq!(parsed_eof.task_id, "eof_1");
        assert_eq!(parsed_eof.summary, "partial");

        let unclosed_cdata = "<task-notification><task-id>cd_err</task-id><summary>head<![CDATA[tail</task-notification>";
        let parsed_cd_err = parse_task_notification(unclosed_cdata).expect("parse unclosed cdata");
        assert_eq!(parsed_cd_err.task_id, "cd_err");
        assert_eq!(parsed_cd_err.summary, "head");
    }

    #[test]
    fn task_ledger_handles_db_write_update_and_delete_failures_via_triggers() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let ledger = TaskLedger::new(dir);
        let db = StateDb::open(dir).expect("open db");

        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER deny_tasks_insert BEFORE INSERT ON tasks \
                 BEGIN SELECT RAISE(ABORT, 'deny insert'); END;",
            )
        })
        .expect("install insert trigger");

        assert!(
            ledger
                .register_handle(
                    "Command running in background with ID: task_ins_fail. Output is being written to: /tmp/f.output",
                    Some("call_f"),
                    Some("sess_f"),
                    "Bash",
                )
                .is_none()
        );
        assert!(ledger.find("task_ins_fail").is_none());

        assert!(
            ledger
                .apply_notification(
                    "<task-notification><task-id>task_n_fail</task-id><status>completed</status><summary>x</summary></task-notification>",
                    Some("sess_f"),
                )
                .is_none()
        );
        assert!(ledger.find("task_n_fail").is_none());

        // Seed one record without session_id, then block updates via trigger.
        db.with_conn(|conn| conn.execute_batch("DROP TRIGGER deny_tasks_insert;"))
            .expect("drop insert trigger");
        let seeded = ledger
            .apply_notification(
                "<task-notification><task-id>task_ok_1</task-id><status>completed</status><summary>seed</summary></task-notification>",
                None,
            )
            .expect("seed task");
        assert_eq!(seeded.session_id, None);

        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER deny_tasks_insert BEFORE INSERT ON tasks \
                 BEGIN SELECT RAISE(ABORT, 'deny replace'); END;",
            )
        })
        .expect("reinstall insert trigger");

        // Backfill session_id failure must not mutate in-memory state.
        assert!(
            ledger
                .apply_notification(
                    "<task-notification><task-id>task_ok_1</task-id><status>completed</status><summary>seed</summary></task-notification>",
                    Some("sess_backfill"),
                )
                .is_none()
        );
        assert_eq!(ledger.find("task_ok_1").expect("find ok").session_id, None);

        // Status update failure must not mutate in-memory state.
        assert!(
            ledger
                .apply_notification(
                    "<task-notification><task-id>task_ok_1</task-id><status>failed</status><summary>new</summary></task-notification>",
                    Some("sess_new"),
                )
                .is_none()
        );
        assert_eq!(
            ledger.find("task_ok_1").expect("find ok").status,
            "completed"
        );

        // Delete failure during prune must leave both in-memory map and DB intact.
        db.with_conn(|conn| {
            conn.execute_batch(
                "DROP TRIGGER deny_tasks_insert; \
                 CREATE TRIGGER deny_tasks_delete BEFORE DELETE ON tasks \
                 BEGIN SELECT RAISE(ABORT, 'deny delete'); END;",
            )
        })
        .expect("install delete trigger");

        let failed_prune = ledger.prune(Some(0), None, seeded.updated_at.saturating_add(1_000));
        assert_eq!(failed_prune.removed, 0);
        assert_eq!(failed_prune.remaining, 1);
        assert!(ledger.find("task_ok_1").is_some());
        let db_count: i64 = db
            .with_conn(|conn| conn.query_row("SELECT COUNT(*) FROM tasks", [], |r| r.get(0)))
            .expect("count tasks");
        assert_eq!(db_count, 1);
    }

    #[test]
    fn task_ledger_prune_enforces_ttl_and_active_non_stale_boundaries() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let db = StateDb::open(dir).expect("open db");

        let insert_rec = |rec: &TaskRecord| {
            let json = serde_json::to_string(rec).expect("serialize rec");
            db.with_conn(|conn| {
                conn.execute(
                    "INSERT INTO tasks (task_id, agent_id, tool_call_id, session_id, status, updated_at, record_json) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        rec.task_id,
                        rec.agent_id,
                        rec.tool_call_id,
                        rec.session_id,
                        rec.status,
                        rec.updated_at,
                        json,
                    ],
                )
            })
            .expect("insert rec");
        };

        let mk = |id: &str, status: &str, created_at: i64, updated_at: i64| TaskRecord {
            task_id: id.to_string(),
            agent_id: None,
            tool_call_id: None,
            session_id: Some("sess_p".to_string()),
            output_file: None,
            kind: "bash".to_string(),
            status: status.to_string(),
            summary: String::new(),
            created_at,
            updated_at,
            stale_after_restart: false,
        };

        // Loaded running task becomes stale_after_restart=true and is prunable.
        insert_rec(&mk("task_stale_run", "running", 1_000, 1_000));
        insert_rec(&mk("task_ttl_fresh", "completed", 9_000, 9_000));
        insert_rec(&mk("task_ttl_expired", "failed", 5_000, 5_000));
        // updated_at == 0 falls back to created_at.
        insert_rec(&mk("task_zero_upd", "completed", 4_000, 0));

        // Corrupt JSON and empty task_id rows must be ignored cleanly during load.
        db.with_conn(|conn| {
            conn.execute(
                "INSERT INTO tasks (task_id, agent_id, tool_call_id, session_id, status, updated_at, record_json) \
                 VALUES ('bad_json', NULL, NULL, NULL, 'completed', 1, 'not-json')",
                [],
            )?;
            let empty_id_json = serde_json::to_string(&mk("", "completed", 1, 1)).expect("json");
            conn.execute(
                "INSERT INTO tasks (task_id, agent_id, tool_call_id, session_id, status, updated_at, record_json) \
                 VALUES ('empty_id', NULL, NULL, NULL, 'completed', 1, ?1)",
                params![empty_id_json],
            )
        })
        .expect("insert ignored rows");

        let ledger = TaskLedger::new(dir);
        // Register an active (non-stale) running task after reload.
        let active = ledger
            .register_handle(
                "Command running in background with ID: task_active_run. Output is being written to: /tmp/active.output",
                Some("call_active"),
                Some("sess_p"),
                "Bash",
            )
            .expect("register active");
        assert!(!active.stale_after_restart);

        let stats = ledger.prune(Some(5_000), None, 10_000);
        assert_eq!(stats.removed, 3);
        assert_eq!(stats.remaining, 2);
        assert!(ledger.find("task_stale_run").is_none());
        assert!(ledger.find("task_ttl_expired").is_none());
        assert!(ledger.find("task_zero_upd").is_none());
        assert!(ledger.find("task_ttl_fresh").is_some());
        assert!(ledger.find("task_active_run").is_some());

        // ttl=0 and max_entries=0 must still preserve active non-stale running task.
        let stats_all = ledger.prune(Some(0), Some(0), 10_000);
        assert_eq!(stats_all.removed, 1);
        assert_eq!(stats_all.remaining, 1);
        assert!(ledger.find("task_ttl_fresh").is_none());
        assert!(ledger.find("task_active_run").is_some());
    }

    #[test]
    fn task_ledger_register_ingest_query_and_wait_cover_remaining_paths() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let out_file = dir.join("job.output");
        std::fs::write(&out_file, "line1\nline2\n").expect("write output file");
        let out_path = out_file.to_string_lossy().to_string();

        let ledger = TaskLedger::new(dir);
        assert!(
            ledger
                .register_handle(
                    "Command running in background with ID: ignored_1. Output is being written to: /tmp/i.output",
                    None,
                    None,
                    "Read",
                )
                .is_none()
        );

        let blocks = vec![
            ExtractedBlock {
                block_id: "b1".to_string(),
                kind: "other".to_string(),
                scope: None,
                label: None,
                bytes: 1,
                raw: "<task-notification><task-id>skip_me</task-id></task-notification>".to_string(),
            },
            ExtractedBlock {
                block_id: "b2".to_string(),
                kind: "task-notice".to_string(),
                scope: None,
                label: None,
                bytes: 1,
                raw: "<task-notification><task-id>ag_path_1</task-id><output-file>/tmp/tasks/ag_path_1.output</output-file><status>completed</status><summary>ok</summary></task-notification>".to_string(),
            },
        ];
        ledger.ingest_blocks(&blocks, Some("sess_i"));
        assert!(ledger.find("skip_me").is_none());
        let ingested = ledger.find("ag_path_1").expect("ingested task");
        assert_eq!(ingested.kind, "agent");

        // Re-registering a terminal task must preserve terminal status.
        let rereg = ledger
            .register_handle(
                "Command running in background with ID: ag_path_1. Output is being written to: /tmp/tasks/ag_path_1.output",
                Some("call_ag"),
                Some("sess_i"),
                "Bash",
            )
            .expect("reregister terminal task");
        assert_eq!(rereg.status, "completed");

        // Seed running task with real output file, and another without file.
        let run_handle = format!(
            "Command running in background with ID: run_with_file. Output is being written to: {out_path}"
        );
        ledger
            .register_handle(&run_handle, Some("call_rf"), Some("sess_q"), "Bash")
            .expect("register run_with_file");
        ledger
            .register_handle(
                "Command running in background with ID: run_no_file. Output is being written to: /nonexistent/missing.output",
                Some("call_nf"),
                Some("sess_q"),
                "Bash",
            )
            .expect("register run_no_file");

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("build runtime");
        rt.block_on(async {
            let unknown = ledger.query("missing_id", false, None).await;
            let uj: Value = serde_json::from_str(&unknown.text).expect("unknown json");
            assert_eq!(uj["reason"], json!("not_registered"));

            let running_nowait = ledger.query("run_with_file", false, None).await;
            let rj: Value = serde_json::from_str(&running_nowait.text).expect("running json");
            assert_eq!(rj["status"], json!("running"));
            assert_eq!(rj["output_file_missing"], json!(false));

            let running_wait = ledger.query("run_no_file", true, Some(10)).await;
            let rwj: Value = serde_json::from_str(&running_wait.text).expect("wait json");
            assert_eq!(rwj["status"], json!("running"));
            assert_eq!(rwj["output_file_missing"], json!(true));

            ledger
                .apply_notification(
                    &format!(
                        "<task-notification><task-id>run_with_file</task-id><output-file>{out_path}</output-file><status>completed</status><summary>finished</summary></task-notification>"
                    ),
                    Some("sess_q"),
                )
                .expect("finish run_with_file");
            let done_with_file = ledger.query("run_with_file", true, Some(10)).await;
            let dwj: Value = serde_json::from_str(&done_with_file.text).expect("done json");
            assert_eq!(dwj["status"], json!("completed"));
            assert_eq!(dwj["output_file_missing"], json!(false));

            let done_missing = ledger.query("ag_path_1", false, None).await;
            let dmj: Value = serde_json::from_str(&done_missing.text).expect("done missing json");
            assert_eq!(dmj["output_file_missing"], json!(true));
        });

        drop(ledger);
        let reloaded = TaskLedger::new(dir);
        rt.block_on(async {
            let stale_missing = reloaded.query("run_no_file", false, None).await;
            let smj: Value = serde_json::from_str(&stale_missing.text).expect("stale missing");
            assert_eq!(smj["reason"], json!("bridge_restarted_without_notice"));
            assert_eq!(smj["output_file_missing"], json!(true));

            // Re-seed a stale task with an existing output file to cover that branch.
            reloaded
                .register_handle(&run_handle, Some("call_rf2"), Some("sess_q"), "Bash")
                .expect("rereg");
            let db = StateDb::open(dir).expect("open db");
            let mut rec = reloaded.find("run_with_file").expect("find");
            rec.status = "running".to_string();
            rec.stale_after_restart = false;
            let raw = serde_json::to_string(&rec).expect("json");
            db.with_conn(|conn| {
                conn.execute(
                    "UPDATE tasks SET status='running', record_json=?1 WHERE task_id='run_with_file'",
                    params![raw],
                )
            })
            .expect("update stale");
            drop(reloaded);
            let reloaded2 = TaskLedger::new(dir);
            let stale_with_file = reloaded2.query("run_with_file", false, None).await;
            let swj: Value = serde_json::from_str(&stale_with_file.text).expect("stale file");
            assert_eq!(swj["reason"], json!("bridge_restarted_without_notice"));
            assert_eq!(swj["output_file_missing"], json!(false));
        });
    }

    #[test]
    fn task_ledger_load_from_db_returns_empty_on_query_error() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let db = StateDb::open(dir).expect("open db");
        let sql = "DROP TABLE tasks; CREATE TABLE tasks (task_id TEXT PRIMARY KEY);";
        db.with_conn(|conn| conn.execute_batch(sql))
            .expect("replace tasks table");

        let ledger = TaskLedger::new(dir);
        assert!(ledger.find("task_missing").is_none());
    }
}
