//! Multi-protocol HTTP/SSE gateway router, multi-backend TurnEngine, and loopback endpoints.

pub mod control_mcp;
pub mod engine;
pub mod router;

pub use engine::{ClientAbort, TurnEngine, quota_windows};
pub use router::{RunningServer, build_router, start_server};
