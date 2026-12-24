//! Multi-protocol HTTP/SSE gateway router, multi-backend TurnEngine, and loopback endpoints.

pub mod control_mcp;
pub mod engine;
pub mod fabric_api;
pub mod router;
pub mod state_api;

pub use engine::{ClientAbort, TurnEngine, quota_windows};
pub use fabric_api::{FabricApiState, fabric_router};
pub use router::{RunningServer, build_router, start_server};
pub use state_api::{StateApiContext, state_api_router};
