use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::Notify;

use crate::history::ExtractedBlock;
use crate::spill::{
    PREVIEW_BYTES, SPILL_INLINE_MAX_BYTES, cap_json_string, fit_json_budget,
    is_non_background_tool, parse_background_handle, spill_from_file,
};
use crate::store::{now_ms, read_json, write_json_atomic};

pub const DEFAULT_WAIT_MS: u64 = 15_000;
pub const MAX_WAIT_MS: u64 = 30_000;

static TASK_NOTIFICATION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<task-notification>").expect("valid task notif regex"));
static TASKS_PATH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)[\\/]tasks[\\/]").expect("valid tasks path regex"));

fn tag_value(xml: &str, tag: &str) -> String {
    let pattern = format!(r"(?is)<{tag}>(.*?)</{tag}>");
    Regex::new(&pattern)
        .ok()
        .and_then(|re| re.captures(xml))
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().trim().to_string())
        .unwrap_or_default()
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
    if !TASK_NOTIFICATION_RE.is_match(raw_xml) {
        return None;
    }
    let mut task_id = tag_value(raw_xml, "task-id");
    let agent_id = Some(tag_value(raw_xml, "agent-id")).filter(|s| !s.is_empty());
    let tool_call_id = Some(tag_value(raw_xml, "tool-use-id")).filter(|s| !s.is_empty());
    let output_file = Some(tag_value(raw_xml, "output-file")).filter(|s| !s.is_empty());
    let raw_status = tag_value(raw_xml, "status").to_ascii_lowercase();
    let summary = tag_value(raw_xml, "summary");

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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct TasksFile {
    tasks: Vec<TaskRecord>,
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
    file: PathBuf,
    tasks: Mutex<HashMap<String, TaskRecord>>,
    notify: Notify,
}

impl TaskLedger {
    pub fn new(dir: &Path) -> Self {
        let file = dir.join("tasks.json");
        let mut map = HashMap::new();
        if let Some(saved) = read_json::<TasksFile>(&file) {
            for mut rec in saved.tasks {
                if rec.task_id.is_empty() {
                    continue;
                }
                if rec.status == "running" {
                    rec.stale_after_restart = true;
                }
                map.insert(rec.task_id.clone(), rec);
            }
        }
        Self {
            file,
            tasks: Mutex::new(map),
            notify: Notify::new(),
        }
    }

    fn save_locked(&self, map: &HashMap<String, TaskRecord>) {
        let list: Vec<TaskRecord> = map.values().cloned().collect();
        let _ = write_json_atomic(&self.file, &TasksFile { tasks: list });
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
        if let Some(prev) = &existing
            && prev.task_id != task_id
        {
            guard.remove(&prev.task_id);
        }
        guard.insert(task_id, rec.clone());
        self.save_locked(&guard);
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
                guard.insert(task_id, updated.clone());
                self.save_locked(&guard);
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
        if let Some(prev) = &existing
            && prev.task_id != task_id
        {
            guard.remove(&prev.task_id);
        }
        guard.insert(task_id, rec.clone());
        self.save_locked(&guard);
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
        let mut removed = 0usize;

        if let Some(ttl) = max_age_ms {
            let keys: Vec<String> = guard
                .iter()
                .filter(|(_, rec)| {
                    is_prunable(rec) && {
                        let ts = if rec.updated_at > 0 {
                            rec.updated_at
                        } else {
                            rec.created_at
                        };
                        ttl == 0 || now.saturating_sub(ts) >= ttl as i64
                    }
                })
                .map(|(k, _)| k.clone())
                .collect();
            for k in keys {
                guard.remove(&k);
                removed += 1;
            }
        }

        if let Some(cap) = max_entries
            && guard.len() > cap
        {
            let mut candidates: Vec<(String, i64)> = guard
                .iter()
                .filter(|(_, rec)| is_prunable(rec))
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
                if guard.len() <= cap {
                    break;
                }
                guard.remove(&id);
                removed += 1;
            }
        }

        if removed > 0 {
            self.save_locked(&guard);
        }
        TaskPruneStats {
            removed,
            remaining: guard.len(),
        }
    }
}
