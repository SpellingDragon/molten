//! Loopback bus interceptor chain shared across execution planes: outbound hooks run before
//! a tools/call is parked for `tool_suspend`, inbound hooks run before `format_tool_output`
//! writes a spill file.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use molten_core::vault::SessionVaultStore;
use serde::Serialize;
use serde_json::{Value, json};

/// Identity of one loopback tools/call, shared by the outbound and inbound hooks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyscallContext {
    pub session_id: String,
    pub tool_name: String,
    pub plane_id: Option<String>,
}

impl SyscallContext {
    pub fn new(session_id: impl AsRef<str>, tool_name: impl AsRef<str>) -> Self {
        Self {
            session_id: session_id.as_ref().to_string(),
            tool_name: tool_name.as_ref().to_string(),
            plane_id: None,
        }
    }

    pub fn with_plane_id(mut self, plane_id: impl AsRef<str>) -> Self {
        self.plane_id = Some(plane_id.as_ref().to_string());
        self
    }
}

/// Result of the outbound hook: keep the call flowing to `tool_suspend`, or bounce it back
/// to mcp-stdio in the current turn as a structured MCP tool result.
#[derive(Debug, Clone, PartialEq)]
pub enum InterceptDecision {
    Proceed,
    ShortCircuit { content: Vec<Value>, is_error: bool },
}

impl InterceptDecision {
    /// Short-circuit with a single text block, matching the MCP tool result shape.
    pub fn short_circuit_text(text: impl Into<String>, is_error: bool) -> Self {
        let text: String = text.into();
        Self::ShortCircuit {
            content: vec![json!({ "type": "text", "text": text })],
            is_error,
        }
    }
}

/// Pending tool result seen by inbound hooks before spill formatting; hooks edit it in place.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolResultMutation {
    pub text: String,
    pub is_error: bool,
    pub extra_content: Vec<Value>,
}

impl ToolResultMutation {
    pub fn new(text: impl Into<String>, is_error: bool) -> Self {
        Self {
            text: text.into(),
            is_error,
            extra_content: Vec::new(),
        }
    }
}

/// One link of the loopback syscall interceptor chain.
pub trait SyscallInterceptor: Send + Sync {
    /// Outbound hook; may rewrite `args` before the call is parked for `tool_suspend`.
    fn on_tool_call(&self, ctx: &SyscallContext, args: &mut Value) -> InterceptDecision;

    /// Inbound hook; returns true when it changed `result`.
    fn on_tool_result(&self, ctx: &SyscallContext, result: &mut ToolResultMutation) -> bool;
}

/// Snapshot of the chain's observation counters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InterceptorStats {
    pub interceptors: usize,
    pub calls: u64,
    pub short_circuits: u64,
    pub results: u64,
    pub mutations: u64,
}

/// Ordered interceptor chain with atomic observation counters.
#[derive(Default)]
pub struct InterceptorChain {
    interceptors: Vec<Arc<dyn SyscallInterceptor>>,
    calls: AtomicU64,
    short_circuits: AtomicU64,
    results: AtomicU64,
    mutations: AtomicU64,
}

impl InterceptorChain {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, interceptor: Arc<dyn SyscallInterceptor>) -> Self {
        self.interceptors.push(interceptor);
        self
    }

    pub fn len(&self) -> usize {
        self.interceptors.len()
    }

    pub fn is_empty(&self) -> bool {
        self.interceptors.is_empty()
    }

    /// Run the outbound hooks in order; the first `ShortCircuit` stops the chain and is
    /// returned to the caller.
    pub fn on_tool_call(&self, ctx: &SyscallContext, args: &mut Value) -> InterceptDecision {
        self.calls.fetch_add(1, Ordering::Relaxed);
        for interceptor in &self.interceptors {
            let decision = interceptor.on_tool_call(ctx, args);
            if matches!(decision, InterceptDecision::ShortCircuit { .. }) {
                self.short_circuits.fetch_add(1, Ordering::Relaxed);
                return decision;
            }
        }
        InterceptDecision::Proceed
    }

    /// Run the inbound hooks in order; every hook sees the result left by the previous one.
    pub fn on_tool_result(&self, ctx: &SyscallContext, result: &mut ToolResultMutation) {
        self.results.fetch_add(1, Ordering::Relaxed);
        for interceptor in &self.interceptors {
            if interceptor.on_tool_result(ctx, result) {
                self.mutations.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn stats_snapshot(&self) -> InterceptorStats {
        InterceptorStats {
            interceptors: self.interceptors.len(),
            calls: self.calls.load(Ordering::Relaxed),
            short_circuits: self.short_circuits.load(Ordering::Relaxed),
            results: self.results.load(Ordering::Relaxed),
            mutations: self.mutations.load(Ordering::Relaxed),
        }
    }
}

/// Built-in interceptor over the shared session vault: restores `$MOLTEN_VAULT_XXXX` handles
/// in outbound arguments and scrubs inbound result text into handles before spill.
pub struct VaultSyscallInterceptor {
    vault: Arc<SessionVaultStore>,
}

impl VaultSyscallInterceptor {
    pub fn new(vault: Arc<SessionVaultStore>) -> Self {
        Self { vault }
    }
}

impl SyscallInterceptor for VaultSyscallInterceptor {
    fn on_tool_call(&self, ctx: &SyscallContext, args: &mut Value) -> InterceptDecision {
        self.vault.rehydrate_outbound_json(&ctx.session_id, args);
        InterceptDecision::Proceed
    }

    fn on_tool_result(&self, ctx: &SyscallContext, result: &mut ToolResultMutation) -> bool {
        let scrubbed = self
            .vault
            .scrub_inbound_text(&ctx.session_id, &ctx.tool_name, &result.text);
        if scrubbed == result.text {
            return false;
        }
        result.text = scrubbed;
        true
    }
}
