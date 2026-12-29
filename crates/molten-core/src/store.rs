use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::Utc;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rand::Rng;
use regex::Regex;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::{FmtContext, SubscriberBuilder};
use tracing_subscriber::registry::LookupSpan;

use crate::planes::PlaneEndpointSpec;

pub const LOG_MAX_BYTES: u64 = 5 * 1024 * 1024;
pub const LOG_KEEP: usize = 3;
pub const STATE_DB_FILENAME: &str = "state.db";

const REQUEST_LOG_FILENAME: &str = "requests.jsonl";
const REQUEST_LOG_TARGET: &str = "molten_request";
const STATE_DB_BUSY_TIMEOUT: Duration = Duration::from_millis(5000);

static LOOPBACK_IPV4_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:::ffff:)?127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$").expect("valid loopback regex")
});

static STATE_DB_POOL: LazyLock<Mutex<HashMap<PathBuf, Weak<StateDb>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

const STATE_DB_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS session_branches (
    ord INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    record_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_session_branches_sid ON session_branches(session_id);

CREATE TABLE IF NOT EXISTS session_archives (
    ord INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    record_gzip BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS session_workspaces (
    workspace_key TEXT PRIMARY KEY,
    session_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS session_watermarks (
    session_id TEXT PRIMARY KEY,
    high_watermark_seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_events (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    at INTEGER NOT NULL,
    kind TEXT NOT NULL,
    plane_id TEXT,
    tool_name TEXT,
    is_error INTEGER,
    subagent_session_id TEXT,
    summary TEXT NOT NULL,
    payload_json TEXT,
    event_json TEXT NOT NULL,
    PRIMARY KEY (session_id, seq)
);

CREATE TABLE IF NOT EXISTS session_transcripts (
    session_id TEXT PRIMARY KEY,
    messages_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_plane_bindings (
    ord INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    client_session_fp TEXT,
    binding_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_session_plane_bindings_sid ON session_plane_bindings(session_id);

CREATE TABLE IF NOT EXISTS session_scope_grafts (
    client_scope TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fabric_endpoints (
    plane_id TEXT PRIMARY KEY,
    spec_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS plane_catalogs (
    catalog_key TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    tools_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    agent_id TEXT,
    tool_call_id TEXT,
    session_id TEXT,
    status TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS context_blocks (
    session_id TEXT NOT NULL,
    ord INTEGER NOT NULL,
    block_id TEXT NOT NULL,
    entry_json TEXT NOT NULL,
    PRIMARY KEY (session_id, block_id)
);
CREATE INDEX IF NOT EXISTS idx_context_blocks_sid_ord ON context_blocks(session_id, ord);

CREATE TABLE IF NOT EXISTS ssh_issued_tokens (
    token TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    label TEXT NOT NULL,
    issued_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ssh_client_tokens (
    cache_key TEXT PRIMARY KEY,
    token TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    label TEXT NOT NULL,
    expires_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS vault_handles (
    session_id TEXT NOT NULL,
    handle TEXT NOT NULL,
    rule TEXT NOT NULL,
    masked_digest TEXT NOT NULL,
    secret_digest TEXT NOT NULL,
    nonce BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (session_id, handle)
);
CREATE INDEX IF NOT EXISTS idx_vault_handles_secret ON vault_handles(session_id, secret_digest);

CREATE TABLE IF NOT EXISTS vault_policies (
    session_id TEXT PRIMARY KEY,
    policy_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS vault_custom_rules (
    ord INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    pattern TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS driver_known_sessions (
    scope_key TEXT NOT NULL,
    session_id TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (scope_key, session_id)
);

CREATE TABLE IF NOT EXISTS backend_cooldowns (
    slot_key TEXT PRIMARY KEY,
    until_ms INTEGER NOT NULL,
    reason TEXT NOT NULL,
    at_ms INTEGER NOT NULL
);
";

pub fn state_db_path(dir: &Path) -> PathBuf {
    dir.join(STATE_DB_FILENAME)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn home_dir() -> PathBuf {
    env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn default_state_dir() -> PathBuf {
    if let Ok(v) = env::var("MOLTEN_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    if let Ok(v) = env::var("BRIDGE_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    home_dir().join(".config").join("molten")
}

pub fn default_log_file(dir: &Path) -> PathBuf {
    for key in ["MOLTEN_LOG", "BRIDGE_LOG"] {
        if let Ok(v) = env::var(key)
            && !v.trim().is_empty()
        {
            return PathBuf::from(v.trim());
        }
    }
    dir.join("molten.log")
}

pub fn is_loopback_host(host: Option<&str>) -> bool {
    let Some(raw) = host else {
        return true;
    };
    let normalized = raw.trim().to_ascii_lowercase();
    if normalized.is_empty()
        || normalized == "localhost"
        || normalized == "::1"
        || normalized == "[::1]"
    {
        return true;
    }
    let unwrapped = normalized
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(&normalized);
    let Some(caps) = LOOPBACK_IPV4_RE.captures(unwrapped) else {
        return false;
    };
    (1..=3).all(|idx| {
        caps.get(idx)
            .and_then(|m| m.as_str().parse::<u16>().ok())
            .is_some_and(|n| n <= 255)
    })
}

pub fn ensure_dir_0700(dir: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

pub fn set_mode_0600(path: &Path) {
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

fn set_state_db_modes(db_path: &Path) {
    set_mode_0600(db_path);
    let base = db_path.as_os_str().to_string_lossy();
    for suffix in ["-wal", "-shm"] {
        let sidecar = PathBuf::from(format!("{base}{suffix}"));
        if sidecar.exists() {
            set_mode_0600(&sidecar);
        }
    }
}

fn sqlite_err(err: rusqlite::Error) -> io::Error {
    io::Error::other(err)
}

fn json_err(err: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}

fn init_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(STATE_DB_SCHEMA_SQL)
}

fn compress_gzip(input: &[u8]) -> io::Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(input)?;
    encoder.finish()
}

fn decompress_gzip(input: &[u8]) -> io::Result<String> {
    let mut decoder = GzDecoder::new(input);
    let mut out = String::new();
    decoder.read_to_string(&mut out)?;
    Ok(out)
}

fn upsert_plane_catalog_tx(
    tx: &Transaction<'_>,
    catalog_key: &str,
    kind: &str,
    tools: &[Value],
    updated_at: i64,
) -> io::Result<()> {
    let tools_json = serde_json::to_string(tools).map_err(json_err)?;
    tx.execute(
        "INSERT INTO plane_catalogs (catalog_key, kind, tools_json, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(catalog_key) DO UPDATE SET
             kind = excluded.kind,
             tools_json = excluded.tools_json,
             updated_at = excluded.updated_at",
        params![catalog_key, kind, tools_json, updated_at],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

pub struct StateDb {
    dir: PathBuf,
    db_path: PathBuf,
    conn: Mutex<Connection>,
}

impl fmt::Debug for StateDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateDb")
            .field("dir", &self.dir)
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl StateDb {
    pub fn open(dir: &Path) -> io::Result<Arc<Self>> {
        ensure_dir_0700(dir)?;
        let canonical_dir = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let mut pool = STATE_DB_POOL
            .lock()
            .map_err(|_| io::Error::other("state db pool lock poisoned"))?;
        pool.retain(|_, weak| weak.strong_count() > 0);
        if let Some(weak) = pool.get(&canonical_dir) {
            if let Some(existing) = weak.upgrade()
                && existing.path().is_file()
            {
                return Ok(existing);
            }
            pool.remove(&canonical_dir);
        }

        let db_path = state_db_path(&canonical_dir);
        let conn = Connection::open(&db_path).map_err(sqlite_err)?;
        set_state_db_modes(&db_path);
        let _mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .map_err(sqlite_err)?;
        conn.busy_timeout(STATE_DB_BUSY_TIMEOUT)
            .map_err(sqlite_err)?;
        conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;")
            .map_err(sqlite_err)?;
        init_schema(&conn).map_err(sqlite_err)?;
        set_state_db_modes(&db_path);

        let db = Arc::new(Self {
            dir: canonical_dir.clone(),
            db_path,
            conn: Mutex::new(conn),
        });
        pool.insert(canonical_dir, Arc::downgrade(&db));
        Ok(db)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn path(&self) -> &Path {
        &self.db_path
    }

    pub(crate) fn with_conn<T, F>(&self, f: F) -> io::Result<T>
    where
        F: FnOnce(&mut Connection) -> rusqlite::Result<T>,
    {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| io::Error::other("state db connection lock poisoned"))?;
        f(&mut conn).map_err(sqlite_err)
    }

    pub(crate) fn with_tx<T, F>(&self, f: F) -> io::Result<T>
    where
        F: FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| io::Error::other("state db connection lock poisoned"))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;
        let out = f(&tx).map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        set_state_db_modes(&self.db_path);
        Ok(out)
    }

    pub(crate) fn with_tx_io<T, F>(&self, f: F) -> io::Result<T>
    where
        F: FnOnce(&Transaction<'_>) -> io::Result<T>,
    {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| io::Error::other("state db connection lock poisoned"))?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sqlite_err)?;
        let out = f(&tx)?;
        tx.commit().map_err(sqlite_err)?;
        set_state_db_modes(&self.db_path);
        Ok(out)
    }

    pub fn journal_mode(&self) -> io::Result<String> {
        self.with_conn(|conn| conn.query_row("PRAGMA journal_mode", [], |row| row.get(0)))
    }

    pub fn load_archived_branch_jsons(&self) -> io::Result<Vec<String>> {
        let blobs = self.with_conn(|conn| {
            let mut stmt =
                conn.prepare("SELECT record_gzip FROM session_archives ORDER BY ord ASC")?;
            let rows = stmt.query_map([], |row| row.get::<_, Vec<u8>>(0))?;
            rows.collect::<rusqlite::Result<Vec<Vec<u8>>>>()
        })?;
        blobs.iter().map(|blob| decompress_gzip(blob)).collect()
    }

    pub fn replace_archived_branch_jsons(&self, entries: &[(String, String)]) -> io::Result<()> {
        let compressed = entries
            .iter()
            .map(|(session_id, record_json)| {
                compress_gzip(record_json.as_bytes()).map(|blob| (session_id.as_str(), blob))
            })
            .collect::<io::Result<Vec<(&str, Vec<u8>)>>>()?;
        self.with_tx(|tx| {
            tx.execute("DELETE FROM session_archives", [])?;
            let mut stmt = tx.prepare(
                "INSERT INTO session_archives (session_id, record_gzip) VALUES (?1, ?2)",
            )?;
            for (session_id, blob) in &compressed {
                stmt.execute(params![session_id, blob])?;
            }
            Ok(())
        })
    }

    pub fn load_fabric_endpoints(&self) -> io::Result<BTreeMap<String, PlaneEndpointSpec>> {
        let rows = self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT plane_id, spec_json FROM fabric_endpoints ORDER BY plane_id ASC",
            )?;
            let mapped = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            mapped.collect::<rusqlite::Result<Vec<(String, String)>>>()
        })?;
        let mut out = BTreeMap::new();
        for (plane_id, spec_json) in rows {
            let spec: PlaneEndpointSpec = serde_json::from_str(&spec_json).map_err(json_err)?;
            out.insert(plane_id, spec);
        }
        Ok(out)
    }

    pub fn load_plane_catalogs(&self) -> io::Result<BTreeMap<String, Vec<Value>>> {
        let rows = self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT catalog_key, tools_json FROM plane_catalogs
                 WHERE kind = 'plane'
                 ORDER BY catalog_key ASC",
            )?;
            let mapped = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            mapped.collect::<rusqlite::Result<Vec<(String, String)>>>()
        })?;
        let mut out = BTreeMap::new();
        for (plane_id, tools_json) in rows {
            let tools: Vec<Value> = serde_json::from_str(&tools_json).map_err(json_err)?;
            out.insert(plane_id, tools);
        }
        Ok(out)
    }

    pub fn upsert_fabric_endpoint_tx(
        &self,
        spec: &PlaneEndpointSpec,
        catalog_change: Option<Option<&[Value]>>,
    ) -> io::Result<()> {
        let spec_json = serde_json::to_string(spec).map_err(json_err)?;
        let now = now_ms();
        self.with_tx_io(|tx| {
            tx.execute(
                "INSERT INTO fabric_endpoints (plane_id, spec_json, updated_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(plane_id) DO UPDATE SET
                     spec_json = excluded.spec_json,
                     updated_at = excluded.updated_at",
                params![spec.plane_id, spec_json, now],
            )
            .map_err(sqlite_err)?;
            match catalog_change {
                Some(Some(tools)) => {
                    upsert_plane_catalog_tx(tx, &spec.plane_id, "plane", tools, now)?;
                }
                Some(None) => {
                    tx.execute(
                        "DELETE FROM plane_catalogs WHERE catalog_key = ?1 AND kind = 'plane'",
                        params![spec.plane_id],
                    )
                    .map_err(sqlite_err)?;
                }
                None => {}
            }
            Ok(())
        })
    }

    pub fn remove_fabric_endpoint_tx(
        &self,
        plane_id: &str,
        clear_catalog: bool,
    ) -> io::Result<bool> {
        self.with_tx(|tx| {
            let deleted = tx.execute(
                "DELETE FROM fabric_endpoints WHERE plane_id = ?1",
                params![plane_id],
            )? > 0;
            if clear_catalog {
                tx.execute(
                    "DELETE FROM plane_catalogs WHERE catalog_key = ?1 AND kind = 'plane'",
                    params![plane_id],
                )?;
            }
            Ok(deleted)
        })
    }

    pub fn save_plane_catalog(&self, plane_id: &str, tools: &[Value]) -> io::Result<()> {
        let now = now_ms();
        self.with_tx_io(|tx| upsert_plane_catalog_tx(tx, plane_id, "plane", tools, now))
    }

    pub fn remove_plane_catalog(&self, plane_id: &str) -> io::Result<()> {
        self.with_tx(|tx| {
            tx.execute(
                "DELETE FROM plane_catalogs WHERE catalog_key = ?1 AND kind = 'plane'",
                params![plane_id],
            )?;
            Ok(())
        })
    }

    pub fn load_ssh_endpoint_catalog(&self, cache_key: &str) -> io::Result<Option<Vec<Value>>> {
        let raw = self.with_conn(|conn| {
            conn.query_row(
                "SELECT tools_json FROM plane_catalogs
                 WHERE catalog_key = ?1 AND kind = 'ssh_endpoint'",
                params![cache_key],
                |row| row.get::<_, String>(0),
            )
            .optional()
        })?;
        match raw {
            Some(tools_json) => {
                let tools: Vec<Value> = serde_json::from_str(&tools_json).map_err(json_err)?;
                Ok(Some(tools))
            }
            None => Ok(None),
        }
    }

    pub fn save_ssh_endpoint_catalog(&self, cache_key: &str, tools: &[Value]) -> io::Result<()> {
        let now = now_ms();
        self.with_tx_io(|tx| upsert_plane_catalog_tx(tx, cache_key, "ssh_endpoint", tools, now))
    }

    pub fn load_driver_known_sessions(&self, scope_key: &str) -> io::Result<BTreeSet<String>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT session_id FROM driver_known_sessions
                 WHERE scope_key = ?1
                 ORDER BY session_id ASC",
            )?;
            let rows = stmt.query_map(params![scope_key], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<BTreeSet<String>>>()
        })
    }

    pub fn has_driver_known_session(&self, scope_key: &str, session_id: &str) -> io::Result<bool> {
        self.with_conn(|conn| {
            let hit = conn
                .query_row(
                    "SELECT 1 FROM driver_known_sessions WHERE scope_key = ?1 AND session_id = ?2",
                    params![scope_key, session_id],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?;
            Ok(hit.is_some())
        })
    }

    pub fn insert_driver_known_session(&self, scope_key: &str, session_id: &str) -> io::Result<()> {
        let now = now_ms();
        self.with_tx(|tx| {
            tx.execute(
                "INSERT INTO driver_known_sessions (scope_key, session_id, updated_at)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(scope_key, session_id) DO UPDATE SET
                     updated_at = excluded.updated_at",
                params![scope_key, session_id, now],
            )?;
            Ok(())
        })
    }

    pub fn remove_driver_known_session(&self, scope_key: &str, session_id: &str) -> io::Result<()> {
        self.with_tx(|tx| {
            tx.execute(
                "DELETE FROM driver_known_sessions WHERE scope_key = ?1 AND session_id = ?2",
                params![scope_key, session_id],
            )?;
            Ok(())
        })
    }

    pub fn replace_driver_known_sessions(
        &self,
        scope_key: &str,
        sessions: &BTreeSet<String>,
    ) -> io::Result<()> {
        let now = now_ms();
        self.with_tx(|tx| {
            tx.execute(
                "DELETE FROM driver_known_sessions WHERE scope_key = ?1",
                params![scope_key],
            )?;
            let mut stmt = tx.prepare(
                "INSERT INTO driver_known_sessions (scope_key, session_id, updated_at)
                 VALUES (?1, ?2, ?3)",
            )?;
            for session_id in sessions {
                stmt.execute(params![scope_key, session_id, now])?;
            }
            Ok(())
        })
    }

    pub fn load_backend_cooldown(&self, slot_key: &str) -> io::Result<Option<(i64, String, i64)>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT until_ms, reason, at_ms FROM backend_cooldowns WHERE slot_key = ?1",
                params![slot_key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
        })
    }

    pub fn save_backend_cooldown(
        &self,
        slot_key: &str,
        until_ms: i64,
        reason: &str,
        at_ms: i64,
    ) -> io::Result<()> {
        self.with_tx(|tx| {
            tx.execute(
                "INSERT INTO backend_cooldowns (slot_key, until_ms, reason, at_ms)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(slot_key) DO UPDATE SET
                     until_ms = excluded.until_ms,
                     reason = excluded.reason,
                     at_ms = excluded.at_ms",
                params![slot_key, until_ms, reason, at_ms],
            )?;
            Ok(())
        })
    }

    pub fn clear_backend_cooldown(&self, slot_key: &str) -> io::Result<()> {
        self.with_tx(|tx| {
            tx.execute(
                "DELETE FROM backend_cooldowns WHERE slot_key = ?1",
                params![slot_key],
            )?;
            Ok(())
        })
    }
}

pub fn write_bytes_atomic_0600(path: &Path, data: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        ensure_dir_0700(parent)?;
    }
    let rand_suffix: u32 = rand::thread_rng().r#gen();
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("payload");
    let tmp_name = format!("{file_name}.{}.{rand_suffix:08x}.tmp", std::process::id());
    let tmp_path = path.with_file_name(tmp_name);
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        set_mode_0600(&tmp_path);
        f.write_all(data)?;
        f.flush()?;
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

pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    let serialized = serde_json::to_vec_pretty(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    write_bytes_atomic_0600(path, &serialized)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    let bytes = fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub fn rotate_file_if_needed(path: &Path, max_bytes: u64, keep: usize) -> bool {
    if max_bytes == 0 {
        return false;
    }
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() || meta.len() < max_bytes {
        return false;
    }
    if keep == 0 {
        return fs::remove_file(path).is_ok();
    }
    let base = path.to_string_lossy();
    for idx in (1..keep).rev() {
        let from = PathBuf::from(format!("{base}.{idx}"));
        if from.exists() {
            let to = PathBuf::from(format!("{base}.{}", idx + 1));
            let _ = fs::rename(from, to);
        }
    }
    fs::rename(path, PathBuf::from(format!("{base}.1"))).is_ok()
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TmpCleanupStats {
    pub removed: usize,
    pub bytes: u64,
}

pub fn cleanup_tmp_files(dir: &Path, max_age_ms: Option<u64>, now: i64) -> TmpCleanupStats {
    let mut out = TmpCleanupStats::default();
    let Some(max_age) = max_age_ms else {
        return out;
    };
    let mut dirs = vec![dir.to_path_buf(), dir.join("spill")];
    if let Ok(entries) = fs::read_dir(dir.join("context")) {
        for ent in entries.flatten() {
            if ent.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                dirs.push(ent.path());
            }
        }
    }
    for target_dir in dirs {
        let Ok(entries) = fs::read_dir(&target_dir) else {
            continue;
        };
        for ent in entries.flatten() {
            let Ok(ft) = ent.file_type() else {
                continue;
            };
            if !ft.is_file() {
                continue;
            }
            let name = ent.file_name();
            if !name.to_string_lossy().ends_with(".tmp") {
                continue;
            }
            let p = ent.path();
            let Ok(meta) = fs::symlink_metadata(&p) else {
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            if max_age > 0
                && let Ok(modified) = meta.modified()
                && let Ok(dur) = modified.duration_since(UNIX_EPOCH)
            {
                let mtime_ms = dur.as_millis() as i64;
                if now.saturating_sub(mtime_ms) < max_age as i64 {
                    continue;
                }
            }
            let len = meta.len();
            if fs::remove_file(&p).is_ok() {
                out.removed += 1;
                out.bytes += len;
            }
        }
    }
    out
}

#[derive(Default)]
struct JsonLineVisitor(Option<String>);

impl Visit for JsonLineVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "json_line" {
            self.0 = Some(value.to_string());
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}
}

struct RawJsonLineFormat;

impl<S, N> FormatEvent<S, N> for RawJsonLineFormat
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> fmt::Result {
        if event.metadata().target() != REQUEST_LOG_TARGET {
            return Ok(());
        }
        let mut visitor = JsonLineVisitor::default();
        event.record(&mut visitor);
        if let Some(line) = visitor.0 {
            writeln!(writer, "{line}")?;
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct RequestLogger {
    dir: PathBuf,
    log_path: PathBuf,
    lock: Mutex<()>,
}

impl RequestLogger {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let log_path = dir.join(REQUEST_LOG_FILENAME);
        Self {
            dir,
            log_path,
            lock: Mutex::new(()),
        }
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    pub fn record(&self, value: Value) {
        let Ok(_guard) = self.lock.lock() else {
            return;
        };
        if ensure_dir_0700(&self.dir).is_err() {
            return;
        }
        let _ = rotate_file_if_needed(&self.log_path, LOG_MAX_BYTES, LOG_KEEP);
        let mut obj = Map::new();
        obj.insert("ts".to_string(), Value::String(Utc::now().to_rfc3339()));
        if let Value::Object(extra) = value {
            for (k, v) in extra {
                obj.insert(k, v);
            }
        }
        let line_str = serde_json::to_string(&Value::Object(obj))
            .expect("json object serialization is infallible");
        // Build the rolling::never appender per write after rotation so rotated inodes are never reused.
        let appender = tracing_appender::rolling::never(&self.dir, REQUEST_LOG_FILENAME);
        let subscriber = SubscriberBuilder::default()
            .event_format(RawJsonLineFormat)
            .with_writer(appender)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(target: REQUEST_LOG_TARGET, json_line = line_str.as_str());
        });
        set_mode_0600(&self.log_path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    const EXPECTED_TABLES: &[&str] = &[
        "session_branches",
        "session_archives",
        "session_workspaces",
        "session_watermarks",
        "session_events",
        "session_transcripts",
        "session_plane_bindings",
        "session_scope_grafts",
        "fabric_endpoints",
        "plane_catalogs",
        "tasks",
        "context_blocks",
        "ssh_issued_tokens",
        "ssh_client_tokens",
        "vault_handles",
        "vault_policies",
        "vault_custom_rules",
        "driver_known_sessions",
        "backend_cooldowns",
    ];

    const EXPECTED_INDEXES: &[&str] = &[
        "idx_session_branches_sid",
        "idx_session_plane_bindings_sid",
        "idx_context_blocks_sid_ord",
        "idx_vault_handles_secret",
    ];

    fn sample_endpoint(plane_id: &str, url: &str) -> PlaneEndpointSpec {
        PlaneEndpointSpec {
            plane_id: plane_id.to_string(),
            mcp_url: url.to_string(),
            auth_env: Some("MOLTEN_TOKEN".to_string()),
            token: None,
            ssh_key: None,
            ssh_auth: None,
        }
    }

    #[test]
    fn state_db_open_sets_0600_wal_and_creates_all_19_tables() {
        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open state db");
        assert!(db.path().is_file());
        assert_eq!(
            db.path().file_name().and_then(|n| n.to_str()),
            Some(STATE_DB_FILENAME)
        );
        assert_eq!(
            db.journal_mode()
                .expect("journal mode")
                .to_ascii_lowercase(),
            "wal"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(db.path())
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "state.db must be 0600, got {mode:o}");
        }

        let tables: BTreeSet<String> = db
            .with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                )?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect()
            })
            .expect("query tables");
        for name in EXPECTED_TABLES {
            assert!(tables.contains(*name), "missing table {name}: {tables:?}");
        }
        assert_eq!(tables.len(), EXPECTED_TABLES.len());

        let indexes: BTreeSet<String> = db
            .with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_%'",
                )?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect()
            })
            .expect("query indexes");
        for name in EXPECTED_INDEXES {
            assert!(indexes.contains(*name), "missing index {name}: {indexes:?}");
        }
    }

    #[test]
    fn state_db_pool_shares_canonical_and_symlink_paths_and_rebuilds_after_drop_or_delete() {
        let tmp = tempdir().expect("tempdir");
        let real_dir = tmp.path().join("real");
        let db1 = StateDb::open(&real_dir).expect("open real");
        let db2 = StateDb::open(&real_dir).expect("reopen real");
        assert!(Arc::ptr_eq(&db1, &db2));

        #[cfg(unix)]
        {
            let link_dir = tmp.path().join("alias");
            std::os::unix::fs::symlink(&real_dir, &link_dir).expect("symlink");
            let db_link = StateDb::open(&link_dir).expect("open symlink");
            assert!(Arc::ptr_eq(&db1, &db_link));
        }

        let canonical_key = db1.dir().to_path_buf();
        let db_file = db1.path().to_path_buf();

        // Physical deletion triggers fresh connection creation on next open.
        fs::remove_file(&db_file).expect("remove db file");
        let db_rebuilt = StateDb::open(&real_dir).expect("rebuild after delete");
        assert!(!Arc::ptr_eq(&db1, &db_rebuilt));
        assert!(db_rebuilt.path().is_file());
        assert_eq!(
            db_rebuilt
                .journal_mode()
                .expect("rebuilt journal mode")
                .to_ascii_lowercase(),
            "wal"
        );

        drop(db1);
        drop(db2);
        drop(db_rebuilt);

        // Opening an unrelated directory prunes dead Weak entries from the pool.
        let other_dir = tmp.path().join("other");
        let _other = StateDb::open(&other_dir).expect("open other");
        let pool = STATE_DB_POOL.lock().expect("pool lock");
        assert!(
            !pool.contains_key(&canonical_key),
            "released StateDb Weak entry should be pruned"
        );
    }

    #[test]
    fn state_db_upsert_fabric_endpoint_tx_rolls_back_on_catalog_trigger_failure() {
        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open state db");
        let initial = sample_endpoint("gpu", "https://gpu-old.example/mcp");
        let initial_tools = vec![json!({ "name": "read_file" })];
        db.upsert_fabric_endpoint_tx(&initial, Some(Some(&initial_tools)))
            .expect("seed endpoint");

        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_catalog_ins BEFORE INSERT ON plane_catalogs
                 BEGIN SELECT RAISE(ABORT, 'disk_fail'); END;
                 CREATE TRIGGER fail_catalog_upd BEFORE UPDATE ON plane_catalogs
                 BEGIN SELECT RAISE(ABORT, 'disk_fail'); END;",
            )
        })
        .expect("install triggers");

        let updated = sample_endpoint("gpu", "https://gpu-new.example/mcp");
        let updated_tools = vec![json!({ "name": "bash" })];
        let err = db
            .upsert_fabric_endpoint_tx(&updated, Some(Some(&updated_tools)))
            .expect_err("trigger failure must propagate as Err");
        assert!(
            err.to_string().contains("disk_fail"),
            "unexpected error: {err}"
        );

        let brand_new = sample_endpoint("cold", "https://cold.example/mcp");
        let err2 = db
            .upsert_fabric_endpoint_tx(&brand_new, Some(Some(&updated_tools)))
            .expect_err("insert trigger failure must propagate as Err");
        assert!(
            err2.to_string().contains("disk_fail"),
            "unexpected error: {err2}"
        );

        let endpoints = db.load_fabric_endpoints().expect("load endpoints");
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints.get("gpu"), Some(&initial));
        assert!(!endpoints.contains_key("cold"));

        let catalogs = db.load_plane_catalogs().expect("load catalogs");
        assert_eq!(catalogs.get("gpu"), Some(&initial_tools));
    }

    #[test]
    fn state_db_fabric_endpoint_and_catalog_lifecycle_persists_across_reopen() {
        let tmp = tempdir().expect("tempdir");
        let ep = sample_endpoint("alpha", "https://alpha.example/mcp");
        let tools_v1 = vec![json!({ "name": "Read" })];
        let tools_v2 = vec![json!({ "name": "Read" }), json!({ "name": "Write" })];
        let ssh_tools = vec![json!({ "name": "Bash" })];

        {
            let db = StateDb::open(tmp.path()).expect("open");
            db.upsert_fabric_endpoint_tx(&ep, Some(Some(&tools_v1)))
                .expect("upsert with catalog");
            db.upsert_fabric_endpoint_tx(
                &sample_endpoint("alpha", "https://alpha-v2.example/mcp"),
                None,
            )
            .expect("upsert keeping catalog");
            db.save_ssh_endpoint_catalog("ssh_key_1", &ssh_tools)
                .expect("save ssh catalog");
        }

        {
            let db = StateDb::open(tmp.path()).expect("reopen");
            let endpoints = db.load_fabric_endpoints().expect("load endpoints");
            assert_eq!(
                endpoints.get("alpha").map(|s| s.mcp_url.as_str()),
                Some("https://alpha-v2.example/mcp")
            );
            assert_eq!(
                db.load_plane_catalogs().expect("load").get("alpha"),
                Some(&tools_v1)
            );
            assert_eq!(
                db.load_ssh_endpoint_catalog("ssh_key_1").expect("ssh load"),
                Some(ssh_tools.clone())
            );
            assert_eq!(
                db.load_ssh_endpoint_catalog("missing")
                    .expect("ssh missing"),
                None
            );

            db.save_plane_catalog("alpha", &tools_v2)
                .expect("save catalog");
            assert_eq!(
                db.load_plane_catalogs().expect("load").get("alpha"),
                Some(&tools_v2)
            );
            db.upsert_fabric_endpoint_tx(&ep, Some(None))
                .expect("upsert clearing catalog");
            assert!(
                !db.load_plane_catalogs()
                    .expect("load")
                    .contains_key("alpha")
            );

            db.save_plane_catalog("alpha", &tools_v1)
                .expect("restore catalog");
            assert!(db.remove_fabric_endpoint_tx("alpha", true).expect("remove"));
            assert!(
                !db.remove_fabric_endpoint_tx("alpha", true)
                    .expect("remove missing")
            );
            assert!(db.load_fabric_endpoints().expect("empty").is_empty());
            assert!(db.load_plane_catalogs().expect("empty").is_empty());

            db.save_plane_catalog("orphan", &tools_v1)
                .expect("save orphan");
            db.remove_plane_catalog("orphan").expect("remove orphan");
            assert!(
                !db.load_plane_catalogs()
                    .expect("load")
                    .contains_key("orphan")
            );
        }
    }

    #[test]
    fn state_db_archives_known_sessions_and_cooldowns_persist_across_reopen() {
        let tmp = tempdir().expect("tempdir");
        let archives = vec![
            (
                "s1".to_string(),
                "{\"id\":\"s1\",\"msg\":\"first\"}".to_string(),
            ),
            (
                "s2".to_string(),
                "{\"id\":\"s2\",\"msg\":\"second\"}".to_string(),
            ),
        ];

        {
            let db = StateDb::open(tmp.path()).expect("open");
            db.replace_archived_branch_jsons(&archives)
                .expect("save archives");
            let raw_header: Vec<u8> = db
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT record_gzip FROM session_archives ORDER BY ord ASC LIMIT 1",
                        [],
                        |row| row.get(0),
                    )
                })
                .expect("read raw blob");
            assert_eq!(&raw_header[..2], &[0x1f, 0x8b], "archive blob must be gzip");

            db.insert_driver_known_session("scope-a", "sess-1")
                .expect("insert");
            db.insert_driver_known_session("scope-a", "sess-2")
                .expect("insert");
            db.insert_driver_known_session("scope-b", "sess-9")
                .expect("insert");
            db.remove_driver_known_session("scope-a", "sess-1")
                .expect("remove");

            db.save_backend_cooldown("slot-1", 123456, "rate_limit", 120000)
                .expect("save cooldown");
            db.save_backend_cooldown("slot-2", 999999, "quota", 900000)
                .expect("save cooldown 2");
            db.clear_backend_cooldown("slot-2")
                .expect("clear cooldown 2");
        }

        {
            let db = StateDb::open(tmp.path()).expect("reopen");
            assert_eq!(
                db.load_archived_branch_jsons().expect("load archives"),
                vec![archives[0].1.clone(), archives[1].1.clone()]
            );

            assert!(
                db.has_driver_known_session("scope-a", "sess-2")
                    .expect("has")
            );
            assert!(
                !db.has_driver_known_session("scope-a", "sess-1")
                    .expect("removed")
            );
            assert!(
                !db.has_driver_known_session("scope-a", "sess-9")
                    .expect("scoped")
            );
            let replacement = BTreeSet::from(["sess-7".to_string(), "sess-8".to_string()]);
            db.replace_driver_known_sessions("scope-a", &replacement)
                .expect("replace");
            assert_eq!(
                db.load_driver_known_sessions("scope-a")
                    .expect("load scope-a"),
                replacement
            );
            assert_eq!(
                db.load_driver_known_sessions("scope-b")
                    .expect("load scope-b"),
                BTreeSet::from(["sess-9".to_string()])
            );

            assert_eq!(
                db.load_backend_cooldown("slot-1").expect("load cooldown"),
                Some((123456, "rate_limit".to_string(), 120000))
            );
            assert_eq!(db.load_backend_cooldown("slot-2").expect("cleared"), None);

            // Corrupt gzip blob surfaces Err rather than silently dropping records.
            db.with_tx(|tx| {
                tx.execute("UPDATE session_archives SET record_gzip = X'000102'", [])?;
                Ok(())
            })
            .expect("corrupt blob");
            assert!(db.load_archived_branch_jsons().is_err());
        }
    }

    #[test]
    fn state_db_with_tx_io_rolls_back_on_error() {
        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open");
        let err = db
            .with_tx_io(|tx| -> io::Result<()> {
                tx.execute(
                    "INSERT INTO session_workspaces (workspace_key, session_id) VALUES ('/w', 's1')",
                    [],
                )
                .map_err(sqlite_err)?;
                Err(io::Error::new(io::ErrorKind::InvalidData, "boom"))
            })
            .expect_err("expected rollback error");
        assert!(err.to_string().contains("boom"));
        let count: i64 = db
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM session_workspaces", [], |r| r.get(0))
            })
            .expect("count");
        assert_eq!(count, 0);
    }

    #[test]
    fn request_logger_writes_0600_jsonl_lines_and_rotates() {
        let tmp = tempdir().expect("tempdir");
        let logger = RequestLogger::new(tmp.path());
        logger.record(json!({
            "why": "backend-switch",
            "backend": "dsh",
            "note": "quoted \"value\" and text"
        }));
        logger.record(json!({
            "why": "steady",
            "seq": 2
        }));

        let raw = fs::read_to_string(logger.log_path()).expect("read requests.jsonl");
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 2, "expected exact 2 JSONL lines: {raw:?}");
        let first: Value = serde_json::from_str(lines[0]).expect("valid json line 1");
        let obj1 = first.as_object().expect("object line 1");
        assert!(obj1.get("ts").and_then(Value::as_str).is_some());
        assert_eq!(obj1.get("why"), Some(&json!("backend-switch")));
        assert_eq!(obj1.get("backend"), Some(&json!("dsh")));
        assert_eq!(obj1.get("note"), Some(&json!("quoted \"value\" and text")));
        assert_eq!(obj1.len(), 4, "must not inject wrapper keys: {obj1:?}");

        let second: Value = serde_json::from_str(lines[1]).expect("valid json line 2");
        assert_eq!(second["seq"], json!(2));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(logger.log_path())
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "requests.jsonl must be 0600, got {mode:o}");
        }

        // Seed file at rotation threshold so next record rotates to .1 and starts a fresh file.
        fs::write(logger.log_path(), vec![b'x'; LOG_MAX_BYTES as usize]).expect("seed big log");
        logger.record(json!({ "why": "after-rotate" }));
        let rotated = PathBuf::from(format!("{}.1", logger.log_path().display()));
        assert!(rotated.is_file(), "expected rotated requests.jsonl.1");
        let fresh = fs::read_to_string(logger.log_path()).expect("read rotated fresh log");
        let fresh_lines: Vec<&str> = fresh.lines().collect();
        assert_eq!(fresh_lines.len(), 1);
        let entry: Value = serde_json::from_str(fresh_lines[0]).expect("valid rotated line");
        assert_eq!(entry["why"], json!("after-rotate"));
    }

    #[test]
    fn state_db_wal_and_shm_sidecars_have_0600_mode() {
        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open state db");
        // Write inside a transaction so SQLite creates both WAL and SHM sidecar files.
        db.insert_driver_known_session("perm-scope", "sess-1")
            .expect("write session");
        assert_eq!(
            db.journal_mode()
                .expect("journal mode")
                .to_ascii_lowercase(),
            "wal"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let base = db.path().as_os_str().to_string_lossy();
            for suffix in ["", "-wal", "-shm"] {
                let path = PathBuf::from(format!("{base}{suffix}"));
                assert!(path.is_file(), "expected sqlite file {}", path.display());
                let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
                assert_eq!(mode, 0o600, "{} must be 0600, got {mode:o}", path.display());
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn state_db_tightens_existing_sidecar_modes_to_0600() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open state db");
        // Write once so SQLite creates real WAL and SHM sidecar files.
        db.insert_driver_known_session("perm-scope", "sess-1")
            .expect("write initial session");
        let base = db.path().as_os_str().to_string_lossy().into_owned();
        let paths: Vec<PathBuf> = ["", "-wal", "-shm"]
            .into_iter()
            .map(|suffix| PathBuf::from(format!("{base}{suffix}")))
            .collect();
        for path in &paths {
            assert!(path.is_file(), "expected sqlite file {}", path.display());
            fs::set_permissions(path, fs::Permissions::from_mode(0o644))
                .expect("loosen sqlite file mode");
            let mode = fs::metadata(path).expect("metadata").permissions().mode() & 0o777;
            assert_eq!(
                mode,
                0o644,
                "{} should start at 0644, got {mode:o}",
                path.display()
            );
        }

        // Subsequent commit calls set_state_db_modes and must re-tighten existing sidecars.
        db.insert_driver_known_session("perm-scope", "sess-2")
            .expect("write second session");
        for path in &paths {
            assert!(path.is_file(), "expected sqlite file {}", path.display());
            let mode = fs::metadata(path).expect("metadata").permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "{} must be 0600, got {mode:o}", path.display());
        }
    }

    #[test]
    fn state_db_remove_fabric_endpoint_tx_false_preserves_plane_catalog() {
        let tmp = tempdir().expect("tempdir");
        let db = StateDb::open(tmp.path()).expect("open state db");
        let ep = sample_endpoint("beta", "https://beta.example/mcp");
        let tools = vec![json!({ "name": "Read" })];
        db.upsert_fabric_endpoint_tx(&ep, Some(Some(&tools)))
            .expect("upsert endpoint with catalog");

        assert!(
            db.remove_fabric_endpoint_tx("beta", false)
                .expect("remove endpoint keeping catalog")
        );
        assert!(
            !db.load_fabric_endpoints()
                .expect("load endpoints")
                .contains_key("beta")
        );
        assert_eq!(
            db.load_plane_catalogs().expect("load catalogs").get("beta"),
            Some(&tools),
            "clear_catalog=false must preserve plane_catalogs row"
        );

        db.upsert_fabric_endpoint_tx(&ep, None)
            .expect("re-insert endpoint");
        assert!(
            db.remove_fabric_endpoint_tx("beta", true)
                .expect("remove endpoint clearing catalog")
        );
        assert!(
            !db.load_fabric_endpoints()
                .expect("load endpoints")
                .contains_key("beta")
        );
        assert!(
            !db.load_plane_catalogs()
                .expect("load catalogs")
                .contains_key("beta"),
            "clear_catalog=true must delete plane_catalogs row"
        );
    }
}
