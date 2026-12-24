//! Multi-protocol HTTP/SSE gateway router, multi-backend TurnEngine, and loopback endpoints.

pub mod auth;
pub mod control_mcp;
pub mod engine;
pub mod fabric_api;
pub mod mcp_serve;
pub mod router;
pub mod state_api;

pub use auth::{MaybePeerIp, auth_router, authorize_request, request_is_non_local};
pub use engine::{ClientAbort, TurnEngine, quota_windows};
pub use fabric_api::{FabricApiState, fabric_router};
pub use mcp_serve::{
    McpServeBackend, McpServeState, McpServeToolResult, mcp_serve_router, normalize_mcp_serve_path,
    run_mcp_serve,
};
pub use router::{RunningServer, build_router, start_server};
pub use state_api::{StateApiContext, state_api_router};
