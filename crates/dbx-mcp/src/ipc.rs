use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};

#[cfg(not(windows))]
use std::{io, sync::Arc};

#[cfg(not(windows))]
use tokio_util::sync::CancellationToken;

#[cfg(not(windows))]
use crate::DbxBackend;

pub const DEFAULT_NAMED_PIPE_NAME: &str = r"\\.\pipe\dbx-mcp";
pub const DEFAULT_IPC_NODE_NAME: &str = "default";
pub const WINDOWS_PIPE_PREFIX: &str = r"\\.\pipe\";
pub const MCP_IPC_PIPE_FILE_NAME: &str = "mcp-ipc-pipe";
pub const MCP_IPC_NODES_DIR_NAME: &str = "mcp-ipc-nodes";
pub const MCP_IPC_NODES_DIR_ENV: &str = "DBX_MCP_IPC_NODES_DIR";

/// Shared registry record written per live DBX Desktop instance so multi-node
/// `dbx-mcp-ipc-client` routers can discover and route across running DBX apps.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpIpcNodeEntry {
    pub node_name: String,
    pub pipe_name: String,
    pub pid: u32,
    pub data_dir: String,
    pub started_at: String,
}

/// Validates and normalizes an IPC node name (`default`, `prod`, `ssh-bastion`, etc.).
pub fn normalize_ipc_node_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MCP IPC node name cannot be empty".to_string());
    }
    if trimmed.len() > 64 {
        return Err("MCP IPC node name must be 64 characters or fewer".to_string());
    }
    if trimmed == "." || trimmed == ".." || trimmed.contains("..") {
        return Err("MCP IPC node name cannot contain relative path segments".to_string());
    }
    if !trimmed.chars().all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')) {
        return Err(
            "MCP IPC node name may contain only ASCII letters, digits, hyphens (-), underscores (_), and dots (.)"
                .to_string(),
        );
    }
    Ok(trimmed.to_string())
}

/// Derives the default Windows Named Pipe path for a normalized IPC node name.
pub fn default_pipe_name_for_node(node_name: &str) -> String {
    if node_name.eq_ignore_ascii_case(DEFAULT_IPC_NODE_NAME) {
        DEFAULT_NAMED_PIPE_NAME.to_string()
    } else {
        format!("{WINDOWS_PIPE_PREFIX}dbx-mcp-{node_name}")
    }
}

/// Returns the shared registry directory for active DBX IPC nodes (`~/.dbx/mcp-ipc-nodes`).
pub fn default_ipc_nodes_dir() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os(MCP_IPC_NODES_DIR_ENV).filter(|value| !value.is_empty()) {
        return Some(PathBuf::from(path));
    }
    dirs::home_dir().map(|home| home.join(".dbx").join(MCP_IPC_NODES_DIR_NAME))
}

/// Enumerates currently open Windows Named Pipe paths (lowercased).
pub fn live_windows_pipe_names() -> Option<HashSet<String>> {
    #[cfg(windows)]
    {
        let entries = fs::read_dir(WINDOWS_PIPE_PREFIX).ok()?;
        let mut names = HashSet::new();
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            let pipe = format!("{WINDOWS_PIPE_PREFIX}{}", file_name.to_string_lossy());
            names.insert(pipe.to_ascii_lowercase());
        }
        Some(names)
    }
    #[cfg(not(windows))]
    {
        None
    }
}

/// Reads registered `node-*.json` entries from `nodes_dir`, optionally filtering
/// out stale entries whose Named Pipe is no longer active on Windows.
pub fn list_ipc_node_entries(nodes_dir: &Path, filter_live_pipes: bool) -> Vec<McpIpcNodeEntry> {
    let Ok(read_dir) = fs::read_dir(nodes_dir) else {
        return Vec::new();
    };
    let live_pipes = if filter_live_pipes { live_windows_pipe_names() } else { None };
    let mut entries = Vec::new();
    for dir_entry in read_dir.flatten() {
        let path = dir_entry.path();
        let is_node_file = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("node-") && name.ends_with(".json"));
        if !is_node_file {
            continue;
        }
        let Ok(content) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(mut entry) = serde_json::from_str::<McpIpcNodeEntry>(&content) else {
            continue;
        };
        if let Ok(normalized_node) = normalize_ipc_node_name(&entry.node_name) {
            entry.node_name = normalized_node;
        } else {
            continue;
        }
        if let Ok(normalized_pipe) = normalize_windows_pipe_name(&entry.pipe_name) {
            entry.pipe_name = normalized_pipe;
        } else {
            continue;
        }
        if let Some(live) = &live_pipes {
            if !live.contains(&entry.pipe_name.to_ascii_lowercase()) {
                continue;
            }
        }
        entries.push(entry);
    }
    entries.sort_by(|left, right| {
        left.node_name
            .to_ascii_lowercase()
            .cmp(&right.node_name.to_ascii_lowercase())
            .then_with(|| left.pid.cmp(&right.pid))
    });
    entries
}

/// Broadcasts MCP permission, connection, or plugin changes to active IPC
/// sessions so clients refresh their tool/resource lists without reconnecting.
#[derive(Clone, Debug)]
pub struct McpIpcChangeNotifier {
    tx: tokio::sync::broadcast::Sender<()>,
}

impl Default for McpIpcChangeNotifier {
    fn default() -> Self {
        Self::new()
    }
}

impl McpIpcChangeNotifier {
    pub fn new() -> Self {
        let (tx, _rx) = tokio::sync::broadcast::channel(32);
        Self { tx }
    }

    pub fn notify_change(&self) {
        let _ = self.tx.send(());
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<()> {
        self.tx.subscribe()
    }
}

/// Normalizes and validates a Windows Named Pipe path.
///
/// Accepts either a full `\\.\pipe\<name>` path (case-insensitive prefix) or a
/// bare `<name>` suffix, returning the canonical `\\.\pipe\<name>` form.
pub fn normalize_windows_pipe_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MCP IPC pipe name cannot be empty".to_string());
    }

    let suffix = if trimmed.len() >= WINDOWS_PIPE_PREFIX.len()
        && trimmed[..WINDOWS_PIPE_PREFIX.len()].eq_ignore_ascii_case(WINDOWS_PIPE_PREFIX)
    {
        &trimmed[WINDOWS_PIPE_PREFIX.len()..]
    } else {
        trimmed
    };

    if suffix.is_empty() {
        return Err("MCP IPC pipe name must include a name after \\\\.\\pipe\\".to_string());
    }
    if suffix.len() > 200 {
        return Err("MCP IPC pipe name must be 200 characters or fewer".to_string());
    }
    if suffix == "." || suffix == ".." || suffix.contains("..") {
        return Err("MCP IPC pipe name cannot contain relative path segments".to_string());
    }
    if suffix
        .chars()
        .any(|ch| ch.is_control() || ch.is_whitespace() || matches!(ch, '\\' | '/' | '*' | '?' | '"' | '<' | '>' | '|'))
    {
        return Err(
            "MCP IPC pipe name contains invalid characters (whitespace, slashes, quotes, or wildcards are not allowed)"
                .to_string(),
        );
    }

    Ok(format!("{WINDOWS_PIPE_PREFIX}{suffix}"))
}

#[cfg(windows)]
mod windows_impl {
    use std::{io, sync::Arc};

    use rmcp::ServiceExt;
    use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
    use tokio::task::JoinSet;
    use tokio_util::sync::CancellationToken;

    use crate::{
        server::{PendingSalesforceWrites, PluginToolsMode, SALESFORCE_WRITE_CONFIRM_TTL},
        with_legacy_discovery_fallback, DbxBackend, DbxMcpServer, McpScope, McpSessionStore,
    };

    use super::McpIpcChangeNotifier;

    /// Binds the first instance of a local-only Windows Named Pipe server.
    ///
    /// Desktop hosts call this synchronously before reporting the IPC service as
    /// running so an invalid or conflicting pipe name fails immediately.
    pub fn bind_named_pipe(pipe_name: &str) -> io::Result<NamedPipeServer> {
        ServerOptions::new().first_pipe_instance(true).reject_remote_clients(true).create(pipe_name)
    }

    fn create_next_named_pipe(pipe_name: &str) -> io::Result<NamedPipeServer> {
        ServerOptions::new().first_pipe_instance(false).reject_remote_clients(true).create(pipe_name)
    }

    /// Serves MCP sessions over a Windows Named Pipe starting from an already
    /// bound first instance until `shutdown` is cancelled.
    pub async fn serve_named_pipe_on_first_instance(
        backend: Arc<dyn DbxBackend>,
        pipe_name: String,
        first_instance: NamedPipeServer,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        serve_named_pipe_on_first_instance_with_notifier(
            backend,
            pipe_name,
            first_instance,
            shutdown,
            McpIpcChangeNotifier::new(),
        )
        .await
    }

    /// Variant of [`serve_named_pipe_on_first_instance`] that pushes standard
    /// `notifications/tools/list_changed` and
    /// `notifications/resources/list_changed` notices whenever `notifier` fires.
    pub async fn serve_named_pipe_on_first_instance_with_notifier(
        backend: Arc<dyn DbxBackend>,
        pipe_name: String,
        first_instance: NamedPipeServer,
        shutdown: CancellationToken,
        notifier: McpIpcChangeNotifier,
    ) -> io::Result<()> {
        let sessions = McpSessionStore::new();
        let pending_salesforce_writes = PendingSalesforceWrites::new(SALESFORCE_WRITE_CONFIRM_TTL);
        let scope = McpScope::from_env();
        let plugin_tools_mode = PluginToolsMode::from_env();
        let mut current = Some(first_instance);
        let mut client_tasks = JoinSet::new();

        eprintln!("DBX MCP Named Pipe listening on {pipe_name}");

        let loop_result: io::Result<()> = loop {
            while client_tasks.try_join_next().is_some() {}

            tokio::select! {
                _ = shutdown.cancelled() => break Ok(()),
                connect_result = current.as_mut().expect("listening pipe instance").connect() => {
                    if let Err(error) = connect_result {
                        break Err(error);
                    }
                }
            }

            let connected_pipe = current.take().expect("connected pipe instance");
            current = Some(match create_next_named_pipe(&pipe_name) {
                Ok(next) => next,
                Err(error) => break Err(error),
            });

            let client_backend = backend.clone();
            let client_scope = scope.clone();
            let client_sessions = sessions.clone();
            let client_pending_writes = pending_salesforce_writes.clone();
            let client_shutdown = shutdown.clone();
            let client_notifier = notifier.clone();

            client_tasks.spawn(async move {
                let mut change_rx = client_notifier.subscribe();
                let server = DbxMcpServer::with_shared_state(
                    client_backend,
                    client_scope,
                    false,
                    plugin_tools_mode,
                    client_sessions,
                    client_pending_writes,
                );
                let transport = with_legacy_discovery_fallback(connected_pipe);
                let session_shutdown = client_shutdown.clone();
                tokio::select! {
                    _ = client_shutdown.cancelled() => {}
                    result = async move {
                        match server.serve(transport).await {
                            Ok(running) => {
                                let peer = running.peer().clone();
                                let notify_shutdown = session_shutdown.clone();
                                let notify_task = tokio::spawn(async move {
                                    loop {
                                        tokio::select! {
                                            _ = notify_shutdown.cancelled() => break,
                                            recv = change_rx.recv() => {
                                                match recv {
                                                    Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                                        // Coalesce bursty UI updates before pushing list_changed.
                                                        tokio::select! {
                                                            _ = notify_shutdown.cancelled() => break,
                                                            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
                                                        }
                                                        while matches!(
                                                            change_rx.try_recv(),
                                                            Ok(()) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
                                                        ) {}
                                                        if let Err(error) = peer.notify_tool_list_changed().await {
                                                            log::debug!("DBX MCP IPC tool list change notification ended: {error}");
                                                            break;
                                                        }
                                                        if let Err(error) = peer.notify_resource_list_changed().await {
                                                            log::debug!("DBX MCP IPC resource list change notification ended: {error}");
                                                            break;
                                                        }
                                                    }
                                                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                                                }
                                            }
                                        }
                                    }
                                });
                                if let Err(error) = running.waiting().await {
                                    log::warn!("DBX MCP IPC session ended with error: {error}");
                                }
                                notify_task.abort();
                                let _ = notify_task.await;
                            }
                            Err(error) => {
                                log::warn!("DBX MCP IPC handshake failed: {error}");
                            }
                        }
                    } => {
                        let _ = result;
                    }
                }
            });
        };

        drop(current);

        let drain_tasks = async { while client_tasks.join_next().await.is_some() {} };
        if tokio::time::timeout(std::time::Duration::from_secs(2), drain_tasks).await.is_err() {
            client_tasks.abort_all();
            while client_tasks.join_next().await.is_some() {}
        }

        close_ipc_sessions_bounded(&backend, &sessions).await;
        loop_result
    }

    /// Binds and serves MCP over a Windows Named Pipe until `shutdown` is cancelled.
    pub async fn serve_named_pipe_with_shutdown(
        backend: Arc<dyn DbxBackend>,
        pipe_name: String,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        serve_named_pipe_with_shutdown_and_notifier(backend, pipe_name, shutdown, McpIpcChangeNotifier::new()).await
    }

    /// Binds and serves MCP over a Windows Named Pipe with live change
    /// notifications until `shutdown` is cancelled.
    pub async fn serve_named_pipe_with_shutdown_and_notifier(
        backend: Arc<dyn DbxBackend>,
        pipe_name: String,
        shutdown: CancellationToken,
        notifier: McpIpcChangeNotifier,
    ) -> io::Result<()> {
        let first_instance = bind_named_pipe(&pipe_name)?;
        serve_named_pipe_on_first_instance_with_notifier(backend, pipe_name, first_instance, shutdown, notifier).await
    }

    async fn close_ipc_sessions_bounded(backend: &Arc<dyn DbxBackend>, sessions: &Arc<McpSessionStore>) {
        let cleanup = async {
            let leftover = sessions.take_all_active().await;
            if !leftover.is_empty() {
                let server = DbxMcpServer::with_runtime_options(backend.clone(), McpScope::from_env(), false);
                server.close_backend_sessions_best_effort(leftover).await;
            }
        };
        if tokio::time::timeout(std::time::Duration::from_secs(10), cleanup).await.is_err() {
            log::warn!("Timed out draining MCP IPC sessions during shutdown");
        }
    }
}

#[cfg(windows)]
pub use windows_impl::{
    bind_named_pipe, serve_named_pipe_on_first_instance, serve_named_pipe_on_first_instance_with_notifier,
    serve_named_pipe_with_shutdown, serve_named_pipe_with_shutdown_and_notifier,
};

#[cfg(not(windows))]
pub async fn serve_named_pipe_with_shutdown(
    _backend: Arc<dyn DbxBackend>,
    _pipe_name: String,
    _shutdown: CancellationToken,
) -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "MCP IPC Named Pipe server is only supported on Windows"))
}

#[cfg(not(windows))]
pub async fn serve_named_pipe_with_shutdown_and_notifier(
    _backend: Arc<dyn DbxBackend>,
    _pipe_name: String,
    _shutdown: CancellationToken,
    _notifier: McpIpcChangeNotifier,
) -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "MCP IPC Named Pipe server is only supported on Windows"))
}

#[cfg(test)]
mod tests {
    use super::{normalize_windows_pipe_name, DEFAULT_NAMED_PIPE_NAME};

    #[test]
    fn normalizes_full_and_bare_pipe_names() {
        assert_eq!(normalize_windows_pipe_name("dbx-mcp").unwrap(), DEFAULT_NAMED_PIPE_NAME);
        assert_eq!(normalize_windows_pipe_name(r"  \\.\pipe\dbx-mcp  ").unwrap(), DEFAULT_NAMED_PIPE_NAME);
        assert_eq!(normalize_windows_pipe_name(r"\\.\PIPE\dbx-custom_1").unwrap(), r"\\.\pipe\dbx-custom_1");
    }

    #[test]
    fn rejects_invalid_pipe_names() {
        assert!(normalize_windows_pipe_name("").is_err());
        assert!(normalize_windows_pipe_name("   ").is_err());
        assert!(normalize_windows_pipe_name(r"\\.\pipe\").is_err());
        assert!(normalize_windows_pipe_name(r"\\.\pipe\a\b").is_err());
        assert!(normalize_windows_pipe_name(r"\\.\pipe\..").is_err());
        assert!(normalize_windows_pipe_name("dbx mcp").is_err());
        assert!(normalize_windows_pipe_name("dbx*mcp").is_err());
    }

    #[test]
    fn notifier_broadcasts_policy_changes_to_subscribers() {
        let notifier = super::McpIpcChangeNotifier::new();
        let mut rx_a = notifier.subscribe();
        let mut rx_b = notifier.subscribe();
        notifier.notify_change();
        assert!(rx_a.try_recv().is_ok());
        assert!(rx_b.try_recv().is_ok());
    }

    #[test]
    fn normalizes_and_derives_pipe_names_for_nodes() {
        assert_eq!(super::normalize_ipc_node_name(" default ").unwrap(), "default");
        assert_eq!(super::normalize_ipc_node_name("prod-ssh_1.eu").unwrap(), "prod-ssh_1.eu");
        assert_eq!(super::default_pipe_name_for_node("default"), DEFAULT_NAMED_PIPE_NAME);
        assert_eq!(super::default_pipe_name_for_node("prod"), r"\\.\pipe\dbx-mcp-prod");

        assert!(super::normalize_ipc_node_name("").is_err());
        assert!(super::normalize_ipc_node_name("..").is_err());
        assert!(super::normalize_ipc_node_name("bad node").is_err());
        assert!(super::normalize_ipc_node_name("bad/node").is_err());
    }

    #[test]
    fn lists_sorted_valid_node_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("node-200.json"),
            r#"{"nodeName":"zeta","pipeName":"\\\\.\\pipe\\dbx-mcp-zeta","pid":200,"dataDir":"C:\\dbx","startedAt":"2026-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("node-100.json"),
            r#"{"nodeName":"alpha","pipeName":"\\\\.\\pipe\\dbx-mcp-alpha","pid":100,"dataDir":"C:\\dbx","startedAt":"2026-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        std::fs::write(dir.path().join("ignored.txt"), "ignore").unwrap();

        let entries = super::list_ipc_node_entries(dir.path(), false);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].node_name, "alpha");
        assert_eq!(entries[1].node_name, "zeta");
    }
}
