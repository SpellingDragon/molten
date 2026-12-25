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

    /// Render the fail-closed error text for outbound arguments that still carry
    /// `$MOLTEN_VAULT_*` handles the session vault cannot resolve.
    pub fn format_unresolved_vault_handles_error(tool_name: &str, unresolved: &[String]) -> String {
        format!(
            "refusing to execute '{tool_name}' with unresolved vault handle(s) [{}]: session vault memory is missing these handles (for example after a cold hub restart); re-read the source on the execution plane first so fresh handles are minted",
            unresolved.join(", ")
        )
    }

    /// Rehydrate handles in outbound `args` for `session_id`, then report any handles
    /// that stay unresolved instead of forwarding them to an execution plane.
    pub fn unredact_json_checked(
        vault: &SessionVaultStore,
        session_id: &str,
        tool_name: &str,
        args: &mut Value,
    ) -> Result<usize, Vec<String>> {
        let restored = vault.rehydrate_outbound_json(session_id, args);
        let unresolved = vault.find_unresolved_handles(session_id, tool_name, args);
        if unresolved.is_empty() {
            Ok(restored)
        } else {
            Err(unresolved)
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
/// in outbound arguments, fails closed when any handle stays unresolved, and scrubs inbound
/// result text into handles before spill.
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
        match InterceptorChain::unredact_json_checked(
            &self.vault,
            &ctx.session_id,
            &ctx.tool_name,
            args,
        ) {
            Ok(_) => InterceptDecision::Proceed,
            Err(unresolved) => InterceptDecision::short_circuit_text(
                InterceptorChain::format_unresolved_vault_handles_error(
                    &ctx.tool_name,
                    &unresolved,
                ),
                true,
            ),
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use molten_core::vault::SessionVaultPolicy;

    const SECRET: &str = "sk-interceptor-0123456789abcdefghijklmnop";

    #[test]
    fn wo_02_5_minted_handle_rehydrates_plaintext_and_proceeds() {
        let vault = Arc::new(SessionVaultStore::new());
        let handle = vault.scrub_inbound_text("sess-warm", "read_file", SECRET);
        assert!(handle.starts_with("$MOLTEN_VAULT_"));
        assert_eq!(handle.len(), "$MOLTEN_VAULT_".len() + 16);

        let mut args = json!({ "nested": [{ "token": format!("key={handle}") }] });
        let restored =
            InterceptorChain::unredact_json_checked(&vault, "sess-warm", "write_file", &mut args)
                .expect("resolved handles pass the checked rehydration");
        assert_eq!(restored, 1);
        assert_eq!(args["nested"][0]["token"], json!(format!("key={SECRET}")));

        let chain =
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone())));
        let mut intercept_args = json!({ "content": format!("token={handle}") });
        let decision = chain.on_tool_call(
            &SyscallContext::new("sess-warm", "write_file"),
            &mut intercept_args,
        );
        assert_eq!(decision, InterceptDecision::Proceed);
        assert_eq!(intercept_args["content"], json!(format!("token={SECRET}")));
        let stats = chain.stats_snapshot();
        assert_eq!(stats.calls, 1);
        assert_eq!(stats.short_circuits, 0);
    }

    #[test]
    fn wo_02_5_cold_restart_dangling_handles_short_circuit_with_error() {
        let hex_handle = "$MOLTEN_VAULT_0000000000000001".to_string();
        let rule_handle = "$MOLTEN_VAULT_openai_key_1".to_string();
        let cold = Arc::new(SessionVaultStore::new());
        let mut args = json!({
            "headers": { "authorization": format!("Bearer {rule_handle}") },
            "body": [format!("token={hex_handle}"), rule_handle.clone()],
        });
        let unresolved =
            InterceptorChain::unredact_json_checked(&cold, "sess-cold", "write_file", &mut args)
                .expect_err("dangling handles block outbound execution");
        assert_eq!(unresolved, vec![hex_handle.clone(), rule_handle.clone()]);

        let expected_text = InterceptorChain::format_unresolved_vault_handles_error(
            "write_file",
            &[hex_handle.clone(), rule_handle.clone()],
        );
        assert_eq!(
            expected_text,
            format!(
                "refusing to execute 'write_file' with unresolved vault handle(s) [{hex_handle}, {rule_handle}]: session vault memory is missing these handles (for example after a cold hub restart); re-read the source on the execution plane first so fresh handles are minted"
            )
        );

        let chain =
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(cold.clone())));
        let mut intercept_args = args.clone();
        let decision = chain.on_tool_call(
            &SyscallContext::new("sess-cold", "write_file"),
            &mut intercept_args,
        );
        assert_eq!(
            decision,
            InterceptDecision::ShortCircuit {
                content: vec![json!({ "type": "text", "text": expected_text })],
                is_error: true,
            }
        );
        let stats = chain.stats_snapshot();
        assert_eq!(stats.calls, 1);
        assert_eq!(stats.short_circuits, 1);
    }

    #[test]
    fn wo_02_5_migrate_session_rehydrates_for_new_session() {
        let vault = Arc::new(SessionVaultStore::new());
        let handle = vault.scrub_inbound_text("old-session", "read_file", SECRET);
        assert_eq!(vault.migrate_session("old-session", "new-session"), 1);

        let mut args = json!({ "content": format!("token={handle}") });
        let restored =
            InterceptorChain::unredact_json_checked(&vault, "new-session", "write_file", &mut args)
                .expect("migrated handles resolve for the new session");
        assert_eq!(restored, 1);
        assert_eq!(args["content"], json!(format!("token={SECRET}")));

        let chain =
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone())));
        let mut intercept_args = json!({ "content": format!("token={handle}") });
        let decision = chain.on_tool_call(
            &SyscallContext::new("new-session", "write_file"),
            &mut intercept_args,
        );
        assert_eq!(decision, InterceptDecision::Proceed);
        assert_eq!(intercept_args["content"], json!(format!("token={SECRET}")));
        assert_eq!(chain.stats_snapshot().short_circuits, 0);
    }

    #[test]
    fn wo_02_5_exempt_tool_and_disabled_policy_do_not_block() {
        let dangling = "$MOLTEN_VAULT_openai_key_1";
        let cold = Arc::new(SessionVaultStore::new());
        cold.set_session_policy(
            "sess-exempt",
            SessionVaultPolicy {
                enabled: true,
                exempt_tools: vec!["write_file".to_string()],
            },
        );
        let exempt_chain =
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(cold.clone())));

        let mut exempt_args = json!({ "content": dangling });
        let exempt_decision = exempt_chain.on_tool_call(
            &SyscallContext::new("sess-exempt", "write_file"),
            &mut exempt_args,
        );
        assert_eq!(exempt_decision, InterceptDecision::Proceed);
        assert_eq!(exempt_args["content"], json!(dangling));
        assert_eq!(exempt_chain.stats_snapshot().short_circuits, 0);

        let mut blocked_args = json!({ "content": dangling });
        let blocked_decision = exempt_chain.on_tool_call(
            &SyscallContext::new("sess-exempt", "read_file"),
            &mut blocked_args,
        );
        assert!(matches!(
            blocked_decision,
            InterceptDecision::ShortCircuit { is_error: true, .. }
        ));
        assert_eq!(exempt_chain.stats_snapshot().short_circuits, 1);

        cold.set_session_policy(
            "sess-disabled",
            SessionVaultPolicy {
                enabled: false,
                exempt_tools: Vec::new(),
            },
        );
        let mut checked_args = json!({ "content": dangling });
        assert_eq!(
            InterceptorChain::unredact_json_checked(
                &cold,
                "sess-disabled",
                "write_file",
                &mut checked_args,
            ),
            Ok(0)
        );
        assert_eq!(checked_args["content"], json!(dangling));
        let disabled_chain =
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(cold)));
        let mut disabled_args = json!({ "content": dangling });
        let disabled_decision = disabled_chain.on_tool_call(
            &SyscallContext::new("sess-disabled", "write_file"),
            &mut disabled_args,
        );
        assert_eq!(disabled_decision, InterceptDecision::Proceed);
        assert_eq!(disabled_chain.stats_snapshot().short_circuits, 0);
    }

    #[test]
    fn wo_02_5_partial_rehydration_reports_only_dangling_handles() {
        let vault = Arc::new(SessionVaultStore::new());
        let minted = vault.scrub_inbound_text("sess-mixed", "read_file", SECRET);
        let dangling = "$MOLTEN_VAULT_openai_key_7".to_string();
        let mut args = json!({
            "first": format!("live={minted}"),
            "second": format!("stale={dangling}"),
        });
        let unresolved =
            InterceptorChain::unredact_json_checked(&vault, "sess-mixed", "write_file", &mut args)
                .expect_err("a dangling handle still blocks outbound execution");
        assert_eq!(unresolved, vec![dangling.clone()]);
        assert_eq!(args["first"], json!(format!("live={SECRET}")));
        assert_eq!(args["second"], json!(format!("stale={dangling}")));
    }
}
