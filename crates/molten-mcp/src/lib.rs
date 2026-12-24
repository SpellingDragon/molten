//! Loopback stdio JSON-RPC 2.0 MCP server, coalescing session pools, and built-in control-plane tools.

pub mod fabric;
pub mod harness_exec;
pub mod interceptor;
pub mod pool;
pub mod stdio;
pub mod tools;

pub use harness_exec::{ColdHarnessConfig, ColdHarnessKind, HarnessMcpExecutor};
