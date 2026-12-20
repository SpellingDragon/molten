use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Utc;
use rand::Rng;
use regex::Regex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

pub const LOG_MAX_BYTES: u64 = 5 * 1024 * 1024;
pub const LOG_KEEP: usize = 3;

static LOOPBACK_IPV4_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:::ffff:)?127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$").expect("valid loopback regex")
});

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

#[derive(Debug)]
pub struct RequestLogger {
    dir: PathBuf,
    log_path: PathBuf,
    lock: Mutex<()>,
}

impl RequestLogger {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        let log_path = dir.join("requests.jsonl");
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
        let _ = ensure_dir_0700(&self.dir);
        let _ = rotate_file_if_needed(&self.log_path, LOG_MAX_BYTES, LOG_KEEP);
        let mut obj = Map::new();
        obj.insert("ts".to_string(), Value::String(Utc::now().to_rfc3339()));
        if let Value::Object(extra) = value {
            for (k, v) in extra {
                obj.insert(k, v);
            }
        }
        let Ok(mut line) = serde_json::to_vec(&Value::Object(obj)) else {
            return;
        };
        line.push(b'\n');
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
        {
            set_mode_0600(&self.log_path);
            let _ = f.write_all(&line);
        }
    }
}
