#![recursion_limit = "256"]

pub mod approval;
pub mod backend;
pub mod diagnostics;
pub mod explain;
pub mod http;
pub mod http_auth;
pub mod ipc;
pub mod paths;
pub mod plugin_tools;
pub mod products;
pub mod runtime;
pub mod server;
pub mod session;
pub mod transaction;
pub mod transport;

pub use backend::{ConnectionSummary, DbxBackend, LocalBackend, UnavailableBackend, WebBackend};
pub use dbx_core::mongo_shell as mongo;
pub use http::{serve_streamable_http_on_listener, serve_streamable_http_with_shutdown, streamable_http_router};
pub use http_auth::HttpAuth;
#[cfg(windows)]
pub use ipc::{bind_named_pipe, serve_named_pipe_on_first_instance, serve_named_pipe_on_first_instance_with_notifier};
pub use ipc::{
    normalize_windows_pipe_name, serve_named_pipe_with_shutdown, serve_named_pipe_with_shutdown_and_notifier,
    McpIpcChangeNotifier, DEFAULT_NAMED_PIPE_NAME, MCP_IPC_PIPE_FILE_NAME,
};
pub use runtime::{HttpRuntimeConfig, McpTransport, RuntimeConfig};
pub use server::{DbxMcpServer, McpScope};
pub use session::McpSessionStore;
pub use transport::with_legacy_discovery_fallback;
