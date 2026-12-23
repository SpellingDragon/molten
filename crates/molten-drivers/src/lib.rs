//! Pluggable upstream ReasoningDriver trait and built-in adapters (acp, dsh, claude-code, gemini-api).

pub mod acp;
pub mod claude_code;
pub mod gemini_api;
pub mod peer;

use std::collections::HashSet;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, UpstreamKind};
use molten_core::history::PromptBlock;
use molten_core::translate::{ModelEntry, UpstreamUsage};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Debug, Clone, Error)]
pub enum DriverError {
    #[error("{0}")]
    Spawn(String),
    #[error("{0}")]
    Rpc(String),
    #[error("{0}")]
    Timeout(String),
    #[error("client disconnected")]
    ClientGone,
    #[error("{0}")]
    McpNotReady(String),
    #[error("{message}")]
    UpstreamHttp {
        status: u16,
        message: String,
        retry_after_ms: Option<u64>,
    },
}

impl DriverError {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::Spawn(_) => "spawn",
            Self::Rpc(_) => "rpc",
            Self::Timeout(_) => "timeout",
            Self::ClientGone => "client_gone",
            Self::McpNotReady(_) => "mcp_not_ready",
            Self::UpstreamHttp { .. } => "http",
        }
    }

    /// Reports whether a turn may fail over to another slot before its first upstream packet
    /// is sent. Connection, availability, timeout and quota failures qualify; client-side
    /// disconnects and request validation errors do not.
    pub fn is_failover_eligible(&self) -> bool {
        match self {
            Self::Spawn(_) | Self::Timeout(_) | Self::McpNotReady(_) => true,
            Self::ClientGone => false,
            Self::UpstreamHttp { status, .. } => *status == 408 || *status == 429 || *status >= 500,
            Self::Rpc(msg) => {
                let lower = msg.to_ascii_lowercase();
                lower.contains("connect")
                    || lower.contains("connection")
                    || lower.contains("unreachable")
                    || lower.contains("unavailable")
                    || lower.contains("disconnected")
                    || lower.contains("timed out")
                    || lower.contains("rate limit")
                    || lower.contains("overloaded")
                    || lower.contains("quota")
            }
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OpenedSession {
    pub session_id: String,
    pub models: Vec<ModelEntry>,
}

#[derive(Debug, Clone, Default)]
pub struct SessionOpenOptions {
    pub mcp_servers: Vec<Value>,
    pub extra: Map<String, Value>,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct PromptOutcome {
    pub response: String,
    pub stop_reason: Option<String>,
    pub usage: Option<UpstreamUsage>,
    pub image_direct_supported: Option<bool>,
}

pub type UpdateCallback = Box<dyn Fn(Value) + Send + Sync + 'static>;

#[async_trait]
pub trait ReasoningDriver: Send + Sync {
    fn kind(&self) -> UpstreamKind;
    fn display_name(&self) -> &'static str;
    fn capabilities(&self) -> CapabilitySnapshot;
    fn set_capabilities(&self, snapshot: CapabilitySnapshot);

    fn uses_per_session_mcp_pool(&self) -> bool {
        true
    }

    async fn ensure_ready(&self) -> Result<(), DriverError> {
        Ok(())
    }

    async fn probe_capabilities(
        &self,
        _timeout_ms: u64,
        _image_timeout_ms: Option<u64>,
    ) -> CapabilitySnapshot {
        self.capabilities()
    }

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError>;

    async fn query_quota(&self) -> Result<Value, DriverError> {
        Err(DriverError::Rpc(
            "quota query is not supported by this driver".to_string(),
        ))
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError>;

    async fn load_session(
        &self,
        session_id: &str,
        opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError>;

    async fn set_model(&self, session_id: &str, model_id: &str) -> Result<(), DriverError>;

    async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError>;

    fn cancel(&self, session_id: &str);

    async fn close_session(&self, session_id: &str, timeout_ms: u64);

    async fn list_saved_sessions(&self) -> Option<HashSet<String>> {
        None
    }

    async fn clean_saved_session(&self, _session_id: &str) -> bool {
        false
    }

    async fn shutdown(&self);
}

pub(crate) mod proc_group {
    use std::time::Duration;
    use tokio::process::Command;

    #[cfg(unix)]
    #[allow(unsafe_code)]
    pub fn configure_process_group(cmd: &mut Command) {
        unsafe {
            cmd.pre_exec(|| {
                let _ = libc::setsid();
                Ok(())
            });
        }
    }

    #[cfg(not(unix))]
    pub fn configure_process_group(_cmd: &mut Command) {}

    #[cfg(unix)]
    #[allow(unsafe_code)]
    pub fn signal_group_or_pid(pid: u32, sig: i32) {
        if pid == 0 {
            return;
        }
        let pgid = -(pid as i32);
        let rc = unsafe { libc::kill(pgid, sig) };
        if rc != 0 {
            unsafe {
                let _ = libc::kill(pid as i32, sig);
            }
        }
    }

    #[cfg(not(unix))]
    pub fn signal_group_or_pid(_pid: u32, _sig: i32) {}

    #[cfg(unix)]
    #[allow(unsafe_code)]
    pub async fn terminate_process_group(pid: u32, grace_ms: u64) {
        if pid == 0 {
            return;
        }
        signal_group_or_pid(pid, libc::SIGTERM);
        if grace_ms > 0 {
            tokio::time::sleep(Duration::from_millis(grace_ms)).await;
        }
        signal_group_or_pid(pid, libc::SIGKILL);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(250);
        while tokio::time::Instant::now() < deadline {
            let rc = unsafe { libc::kill(-(pid as i32), 0) };
            if rc != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ESRCH) {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[cfg(not(unix))]
    pub async fn terminate_process_group(_pid: u32, _grace_ms: u64) {}
}
