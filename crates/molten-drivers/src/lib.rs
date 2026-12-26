//! Pluggable upstream ReasoningDriver trait and built-in adapters (acp, dsh, claude-code, gemini-api, codex).

pub mod acp;
pub mod claude_code;
pub mod codex;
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

fn contains_http_status(lower: &str, code: &str) -> bool {
    let bytes = lower.as_bytes();
    let needle = code.as_bytes();
    let mut start = 0;
    while let Some(rel) = lower[start..].find(code) {
        let idx = start + rel;
        let before_ok = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric();
        let after_idx = idx + needle.len();
        let after_ok = after_idx == bytes.len() || !bytes[after_idx].is_ascii_alphanumeric();
        if before_ok && after_ok {
            return true;
        }
        start = idx + 1;
    }
    false
}

fn is_network_or_availability_rpc(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("connect")
        || lower.contains("unreachable")
        || lower.contains("unavailable")
        || lower.contains("disconnected")
        || lower.contains("timed out")
        || lower.contains("overloaded")
        || lower.contains("econnrefused")
        || lower.contains("econnreset")
        || lower.contains("etimedout")
        || lower.contains("ehostunreach")
        || lower.contains("enetunreach")
        || lower.contains("socket hang up")
        || lower.contains("network error")
        || lower.contains("fetch failed")
        || contains_http_status(&lower, "408")
        || contains_http_status(&lower, "502")
        || contains_http_status(&lower, "503")
        || contains_http_status(&lower, "504")
}

fn is_request_validation_rpc(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("context length")
        || lower.contains("prompt is too long")
        || lower.contains("too many tokens")
        || lower.contains("token limit")
        || lower.contains("invalid model")
        || lower.contains("model not found")
        || lower.contains("unknown model")
        || lower.contains("invalid_request_error")
        || contains_http_status(&lower, "400")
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

    pub fn is_rate_limit(&self) -> bool {
        match self {
            Self::UpstreamHttp { status: 429, .. } => true,
            Self::Rpc(msg) | Self::UpstreamHttp { message: msg, .. } => {
                let lower = msg.to_ascii_lowercase();
                lower.contains("quota")
                    || contains_http_status(&lower, "429")
                    || lower.contains("rate limit")
                    || lower.contains("rate-limit")
                    || lower.contains("resource exhausted")
                    || lower.contains("usage limit")
                    || lower.contains("credit limit")
                    || lower.contains("insufficient credits")
                    || lower.contains("out of credits")
                    || lower.contains("billing limit")
            }
            _ => false,
        }
    }

    pub fn is_account_forbidden(&self) -> bool {
        match self {
            Self::UpstreamHttp { status: 403, .. } => true,
            Self::Rpc(msg) | Self::UpstreamHttp { message: msg, .. } => {
                let lower = msg.to_ascii_lowercase();
                lower.contains("disabled")
                    || contains_http_status(&lower, "403")
                    || lower.contains("permission denied")
                    || lower.contains("terms of service")
            }
            _ => false,
        }
    }

    pub fn is_auth_error(&self) -> bool {
        match self {
            Self::UpstreamHttp { status: 401, .. } => true,
            Self::Rpc(msg) | Self::UpstreamHttp { message: msg, .. } => {
                let lower = msg.to_ascii_lowercase();
                lower.contains("no api key")
                    || lower.contains("missing_credential")
                    || lower.contains("missing api key")
                    || lower.contains("not authenticated")
                    || lower.contains("unauthorized")
                    || lower.contains("invalid api key")
                    || lower.contains("authentication failed")
                    || contains_http_status(&lower, "401")
            }
            _ => false,
        }
    }

    pub fn is_slot_fault(&self) -> bool {
        match self {
            Self::Spawn(_) | Self::Timeout(_) => true,
            Self::ClientGone | Self::McpNotReady(_) => false,
            Self::UpstreamHttp { status, .. } => {
                *status == 401
                    || *status == 403
                    || *status == 408
                    || *status == 429
                    || *status >= 500
                    || self.is_rate_limit()
                    || self.is_account_forbidden()
                    || self.is_auth_error()
            }
            Self::Rpc(msg) => {
                self.is_rate_limit()
                    || self.is_account_forbidden()
                    || self.is_auth_error()
                    || is_network_or_availability_rpc(msg)
            }
        }
    }

    pub fn is_failover_eligible(&self) -> bool {
        match self {
            Self::McpNotReady(_) => true,
            _ => self.is_slot_fault(),
        }
    }

    pub fn is_session_rebuild_eligible(&self) -> bool {
        match self {
            Self::Rpc(msg) => !self.is_slot_fault() && !is_request_validation_rpc(msg),
            _ => false,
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

#[cfg(test)]
mod tests {
    use super::DriverError;

    #[test]
    fn classifies_single_session_vs_slot_faults_without_uuid_false_positives() {
        let uuid_collision = DriverError::Rpc(
            "Error: Session ID 817159ba-401a-403b-8429-12345678502a is already in use.".into(),
        );
        assert!(!uuid_collision.is_rate_limit());
        assert!(!uuid_collision.is_account_forbidden());
        assert!(!uuid_collision.is_auth_error());
        assert!(!uuid_collision.is_slot_fault());
        assert!(!uuid_collision.is_failover_eligible());
        assert!(uuid_collision.is_session_rebuild_eligible());

        let exited = DriverError::Rpc("claude process exited without output".into());
        assert!(!exited.is_slot_fault());
        assert!(exited.is_session_rebuild_eligible());

        let credit_limit = DriverError::Rpc(
            "You've reached your credit usage limit. Please upgrade your subscription plan to get more resources."
                .into(),
        );
        assert!(credit_limit.is_rate_limit());
        assert!(credit_limit.is_slot_fault());
        assert!(credit_limit.is_failover_eligible());
        assert!(!credit_limit.is_session_rebuild_eligible());

        let auth_err = DriverError::Rpc("HTTP 401 Unauthorized: invalid api key".into());
        assert!(auth_err.is_auth_error());
        assert!(auth_err.is_slot_fault());
        assert!(auth_err.is_failover_eligible());
        assert!(!auth_err.is_session_rebuild_eligible());

        let timeout = DriverError::Timeout("claude prompt timed out".into());
        assert!(timeout.is_slot_fault());
        assert!(timeout.is_failover_eligible());
        assert!(!timeout.is_session_rebuild_eligible());

        let bad_req = DriverError::Rpc("HTTP 400: prompt is too long (context length)".into());
        assert!(!bad_req.is_slot_fault());
        assert!(!bad_req.is_failover_eligible());
        assert!(!bad_req.is_session_rebuild_eligible());
    }
}
