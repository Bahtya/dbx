use std::{
    collections::VecDeque,
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use dbx_core::{
    connection::AppState,
    storage::{McpIpcServerSettings, DEFAULT_MCP_IPC_NODE_NAME},
};
#[cfg(windows)]
use dbx_mcp::{bind_named_pipe, serve_named_pipe_on_first_instance_with_notifier, DbxBackend, LocalBackend};
use dbx_mcp::{
    default_ipc_nodes_dir, default_pipe_name_for_node, list_ipc_node_entries, normalize_ipc_node_name,
    normalize_windows_pipe_name, McpIpcChangeNotifier, McpIpcNodeEntry, MCP_IPC_PIPE_FILE_NAME,
};
use serde::Serialize;
use tauri::State;
use tokio_util::sync::CancellationToken;

const CLIENT_BIN_NAME: &str = if cfg!(windows) { "dbx-mcp-ipc-client.exe" } else { "dbx-mcp-ipc-client" };
const IPC_NODE_NAME_ENV: &str = "DBX_IPC_NODE_NAME";

/// Owns the optional in-process Windows Named Pipe MCP server.
/// Kept separate from `AppState` because this is desktop runtime state.
pub struct McpIpcServerState {
    data_dir: PathBuf,
    nodes_dir: Option<PathBuf>,
    operation_lock: tokio::sync::Mutex<()>,
    server: Mutex<Option<RunningServer>>,
    desired_config: Mutex<Option<McpIpcServerSettings>>,
    diagnostics: Arc<Mutex<McpIpcServerDiagnostics>>,
    supervisor: Mutex<Option<HealthSupervisor>>,
    next_supervisor_id: AtomicU64,
    change_notifier: McpIpcChangeNotifier,
}

struct RunningServer {
    node_name: String,
    pipe_name: String,
    cancellation: CancellationToken,
    task: tauri::async_runtime::JoinHandle<()>,
}

struct HealthSupervisor {
    id: u64,
    cancellation: CancellationToken,
}

#[derive(Default)]
struct McpIpcServerDiagnostics {
    last_error: Option<String>,
    logs: VecDeque<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpIpcServerStatus {
    pub supported: bool,
    pub enabled: bool,
    pub running: bool,
    pub node_name: Option<String>,
    pub pipe_name: Option<String>,
    pub pid: u32,
    pub client_command: Option<String>,
    pub data_dir: String,
    pub last_error: Option<String>,
    pub recent_logs: Vec<String>,
    pub active_nodes: Vec<McpIpcNodeEntry>,
}

impl McpIpcServerState {
    pub fn new(data_dir: PathBuf) -> Self {
        Self::new_with_nodes_dir(data_dir, default_ipc_nodes_dir())
    }

    pub fn new_with_nodes_dir(data_dir: PathBuf, nodes_dir: Option<PathBuf>) -> Self {
        Self {
            data_dir,
            nodes_dir,
            operation_lock: tokio::sync::Mutex::new(()),
            server: Mutex::new(None),
            desired_config: Mutex::new(None),
            diagnostics: Arc::new(Mutex::new(McpIpcServerDiagnostics::default())),
            supervisor: Mutex::new(None),
            next_supervisor_id: AtomicU64::new(1),
            change_notifier: McpIpcChangeNotifier::new(),
        }
    }

    pub fn notify_policy_changed(&self) {
        self.change_notifier.notify_change();
    }

    fn current_desired_config(&self) -> Option<McpIpcServerSettings> {
        self.desired_config.lock().unwrap_or_else(|error| error.into_inner()).clone()
    }

    fn set_desired_config(&self, settings: Option<McpIpcServerSettings>) {
        *self.desired_config.lock().unwrap_or_else(|error| error.into_inner()) = settings;
    }

    fn pipe_file_path(&self) -> PathBuf {
        self.data_dir.join(MCP_IPC_PIPE_FILE_NAME)
    }

    fn node_registry_path(&self) -> Option<PathBuf> {
        self.nodes_dir.as_ref().map(|dir| dir.join(format!("node-{}.json", std::process::id())))
    }

    fn list_active_nodes(&self) -> Vec<McpIpcNodeEntry> {
        let Some(dir) = &self.nodes_dir else {
            return Vec::new();
        };
        list_ipc_node_entries(dir, cfg!(windows))
    }

    #[cfg(any(windows, test))]
    fn write_pipe_file(&self, pipe_name: &str) -> Result<(), String> {
        fs::create_dir_all(&self.data_dir)
            .map_err(|error| format!("failed to create MCP IPC data directory: {error}"))?;
        fs::write(self.pipe_file_path(), pipe_name)
            .map_err(|error| format!("failed to write MCP IPC discovery file: {error}"))
    }

    #[cfg(any(windows, test))]
    fn write_node_registry_entry(&self, node_name: &str, pipe_name: &str) -> Result<(), String> {
        let Some(path) = self.node_registry_path() else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| format!("failed to create MCP IPC nodes directory: {error}"))?;
        }
        let entry = McpIpcNodeEntry {
            node_name: node_name.to_string(),
            pipe_name: pipe_name.to_string(),
            pid: std::process::id(),
            data_dir: self.data_dir.to_string_lossy().into_owned(),
            started_at: chrono::Utc::now().to_rfc3339(),
        };
        let payload = serde_json::to_string_pretty(&entry).map_err(|error| error.to_string())?;
        fs::write(&path, payload).map_err(|error| format!("failed to write MCP IPC node registry entry: {error}"))
    }

    fn remove_pipe_file_if_owned(&self, owned_pipe_name: Option<&str>) {
        let path = self.pipe_file_path();
        if let Some(expected_pipe) = owned_pipe_name {
            if let Ok(current) = fs::read_to_string(&path) {
                let current_trimmed = current.trim();
                if !current_trimmed.is_empty() && !current_trimmed.eq_ignore_ascii_case(expected_pipe) {
                    return;
                }
            }
        }
        let _ = remove_file_ignoring_not_found(&path);
    }

    fn remove_node_registry_entry(&self) {
        if let Some(path) = self.node_registry_path() {
            let _ = remove_file_ignoring_not_found(&path);
        }
    }

    fn status(&self, settings: &McpIpcServerSettings) -> McpIpcServerStatus {
        let mut server = self.server.lock().unwrap_or_else(|error| error.into_inner());
        let running = server.as_ref().is_some_and(|server| !server.task.inner().is_finished());
        let running_info =
            server.as_ref().filter(|_| running).map(|server| (server.node_name.clone(), server.pipe_name.clone()));
        if !running {
            *server = None;
        }
        let (node_name, pipe_name) = if settings.enabled {
            match running_info {
                Some((node, pipe)) => (Some(node), Some(pipe)),
                None => (
                    normalize_ipc_node_name(&settings.node_name).ok(),
                    normalize_windows_pipe_name(&settings.pipe_name).ok(),
                ),
            }
        } else {
            (None, None)
        };
        let diagnostics = self.diagnostics.lock().unwrap_or_else(|error| error.into_inner());
        McpIpcServerStatus {
            supported: cfg!(windows),
            enabled: settings.enabled,
            running,
            node_name,
            pipe_name,
            pid: std::process::id(),
            client_command: detect_ipc_client_binary().map(|path| path.to_string_lossy().into_owned()),
            data_dir: self.data_dir.to_string_lossy().into_owned(),
            last_error: diagnostics.last_error.clone(),
            recent_logs: diagnostics.logs.iter().cloned().collect(),
            active_nodes: self.list_active_nodes(),
        }
    }

    fn record_error(&self, error: String) {
        let mut diagnostics = self.diagnostics.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        diagnostics.last_error = Some(error.clone());
        push_log(&mut diagnostics, format!("ERROR {error}"));
    }

    fn cancel_health_supervisor(&self) {
        let supervisor = self.supervisor.lock().unwrap_or_else(|error| error.into_inner()).take();
        if let Some(supervisor) = supervisor {
            supervisor.cancellation.cancel();
        }
    }

    fn claim_health_supervisor(&self) -> Option<(u64, CancellationToken)> {
        let mut supervisor = self.supervisor.lock().unwrap_or_else(|error| error.into_inner());
        if supervisor.is_some() {
            return None;
        }
        let id = self.next_supervisor_id.fetch_add(1, Ordering::Relaxed);
        let cancellation = CancellationToken::new();
        *supervisor = Some(HealthSupervisor { id, cancellation: cancellation.clone() });
        Some((id, cancellation))
    }

    fn release_health_supervisor(&self, id: u64) {
        let mut supervisor = self.supervisor.lock().unwrap_or_else(|error| error.into_inner());
        if supervisor.as_ref().is_some_and(|supervisor| supervisor.id == id) {
            *supervisor = None;
        }
    }

    async fn stop_locked(&self) {
        let running_server = {
            let mut server = self.server.lock().unwrap_or_else(|error| error.into_inner());
            server.take()
        };
        let owned_pipe = running_server.as_ref().map(|server| server.pipe_name.clone());
        if let Some(server) = running_server {
            server.cancellation.cancel();
            let mut task = server.task;
            if tokio::time::timeout(std::time::Duration::from_secs(3), &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        self.remove_node_registry_entry();
        self.remove_pipe_file_if_owned(owned_pipe.as_deref());
    }

    async fn stop(&self) {
        let _operation = self.operation_lock.lock().await;
        self.stop_locked().await;
    }

    fn check_conflicts_with_other_instances(&self, node_name: &str, pipe_name: &str) -> Result<(), String> {
        let my_pid = std::process::id();
        for entry in self.list_active_nodes() {
            if entry.pid == my_pid {
                continue;
            }
            if entry.node_name.eq_ignore_ascii_case(node_name) {
                return Err(format!(
                    "MCP IPC node name '{}' is already in use by another running DBX instance (PID {})",
                    entry.node_name, entry.pid
                ));
            }
            if entry.pipe_name.eq_ignore_ascii_case(pipe_name) {
                return Err(format!(
                    "MCP IPC Named Pipe '{}' is already in use by another running DBX instance (PID {}, node '{}')",
                    entry.pipe_name, entry.pid, entry.node_name
                ));
            }
        }
        Ok(())
    }

    async fn start(&self, app_state: Arc<AppState>, settings: &McpIpcServerSettings) -> Result<(), String> {
        let _operation = self.operation_lock.lock().await;
        let node_name = normalize_ipc_node_name(&settings.node_name)?;
        let pipe_name = if settings.pipe_name.trim().is_empty() {
            default_pipe_name_for_node(&node_name)
        } else {
            normalize_windows_pipe_name(&settings.pipe_name)?
        };
        self.check_conflicts_with_other_instances(&node_name, &pipe_name)?;

        let previous = self
            .server
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(|server| (server.node_name.clone(), server.pipe_name.clone()));

        match self.start_with_pipe_locked(app_state.clone(), &node_name, &pipe_name).await {
            Ok(()) => Ok(()),
            Err(error) => {
                if let Some((prev_node, prev_pipe)) = previous {
                    if let Err(restore_error) = self.start_with_pipe_locked(app_state, &prev_node, &prev_pipe).await {
                        return Err(format!(
                            "{error}; additionally failed to restore the previous MCP IPC service: {restore_error}"
                        ));
                    }
                }
                Err(error)
            }
        }
    }

    async fn start_with_auto_fallback(
        &self,
        app_state: Arc<AppState>,
        settings: &McpIpcServerSettings,
    ) -> Result<McpIpcServerSettings, String> {
        let _operation = self.operation_lock.lock().await;
        let env_node = std::env::var(IPC_NODE_NAME_ENV).ok().filter(|value| !value.trim().is_empty());
        let base_node = if let Some(override_node) = env_node {
            normalize_ipc_node_name(&override_node)?
        } else {
            normalize_ipc_node_name(&settings.node_name).unwrap_or_else(|_| DEFAULT_MCP_IPC_NODE_NAME.to_string())
        };
        let base_pipe = if settings.pipe_name.trim().is_empty() || !base_node.eq_ignore_ascii_case(&settings.node_name)
        {
            default_pipe_name_for_node(&base_node)
        } else {
            normalize_windows_pipe_name(&settings.pipe_name).unwrap_or_else(|_| default_pipe_name_for_node(&base_node))
        };

        let existing_nodes = self.list_active_nodes();
        let candidates = build_collision_free_candidates(&base_node, &base_pipe, &existing_nodes, std::process::id());
        let mut last_error = String::new();
        for (candidate_node, candidate_pipe) in candidates {
            match self.start_with_pipe_locked(app_state.clone(), &candidate_node, &candidate_pipe).await {
                Ok(()) => {
                    let resolved =
                        McpIpcServerSettings { enabled: true, node_name: candidate_node, pipe_name: candidate_pipe };
                    self.set_desired_config(Some(resolved.clone()));
                    return Ok(resolved);
                }
                Err(error) => {
                    last_error = error;
                }
            }
        }
        Err(if last_error.is_empty() {
            "failed to find an available MCP IPC node name and Named Pipe".to_string()
        } else {
            last_error
        })
    }

    #[cfg(windows)]
    async fn start_with_pipe_locked(
        &self,
        app_state: Arc<AppState>,
        node_name: &str,
        pipe_name: &str,
    ) -> Result<(), String> {
        self.stop_locked().await;
        let first_instance = bind_named_pipe(pipe_name)
            .map_err(|error| format!("failed to bind MCP Named Pipe at {pipe_name}: {error}"))?;
        if let Err(error) = self.write_pipe_file(pipe_name) {
            drop(first_instance);
            return Err(error);
        }
        if let Err(error) = self.write_node_registry_entry(node_name, pipe_name) {
            drop(first_instance);
            self.remove_pipe_file_if_owned(Some(pipe_name));
            return Err(error);
        }

        let cancellation = CancellationToken::new();
        let diagnostics = self.diagnostics.clone();
        let backend: Arc<dyn DbxBackend> = Arc::new(LocalBackend::from_app_state(app_state, self.data_dir.clone()));
        let shutdown = cancellation.clone();
        let notifier = self.change_notifier.clone();
        let pipe_for_task = pipe_name.to_string();
        let node_for_log = node_name.to_string();
        let pipe_for_log = pipe_name.to_string();
        let task = tauri::async_runtime::spawn(async move {
            let result = serve_named_pipe_on_first_instance_with_notifier(
                backend,
                pipe_for_task,
                first_instance,
                shutdown.clone(),
                notifier,
            )
            .await;
            if let Err(error) = result {
                let mut diagnostics = diagnostics.lock().unwrap_or_else(|error| error.into_inner());
                let message = format!("MCP IPC service stopped unexpectedly: {error}");
                diagnostics.last_error = Some(message.clone());
                push_log(&mut diagnostics, format!("ERROR {message}"));
            } else if !shutdown.is_cancelled() {
                let mut diagnostics = diagnostics.lock().unwrap_or_else(|error| error.into_inner());
                let message = "MCP IPC service stopped unexpectedly".to_string();
                diagnostics.last_error = Some(message.clone());
                push_log(&mut diagnostics, format!("ERROR {message}"));
            }
        });
        *self.server.lock().unwrap_or_else(|error| error.into_inner()) = Some(RunningServer {
            node_name: node_name.to_string(),
            pipe_name: pipe_name.to_string(),
            cancellation,
            task,
        });
        {
            let mut diagnostics = self.diagnostics.lock().unwrap_or_else(|error| error.into_inner());
            diagnostics.last_error = None;
            push_log(&mut diagnostics, format!("MCP IPC node '{node_for_log}' started on {pipe_for_log}"));
        }
        Ok(())
    }

    #[cfg(not(windows))]
    async fn start_with_pipe_locked(
        &self,
        _app_state: Arc<AppState>,
        _node_name: &str,
        _pipe_name: &str,
    ) -> Result<(), String> {
        self.stop_locked().await;
        Err("MCP IPC Named Pipe service is only supported on Windows".to_string())
    }
}

impl Drop for McpIpcServerState {
    fn drop(&mut self) {
        if let Some(supervisor) = self.supervisor.get_mut().unwrap_or_else(|error| error.into_inner()).take() {
            supervisor.cancellation.cancel();
        }
        let owned_pipe = {
            let server = self.server.get_mut().unwrap_or_else(|error| error.into_inner()).take();
            if let Some(server) = server {
                let pipe = server.pipe_name.clone();
                server.cancellation.cancel();
                server.task.abort();
                Some(pipe)
            } else {
                None
            }
        };
        self.remove_node_registry_entry();
        self.remove_pipe_file_if_owned(owned_pipe.as_deref());
    }
}

fn build_collision_free_candidates(
    base_node: &str,
    base_pipe: &str,
    existing_nodes: &[McpIpcNodeEntry],
    my_pid: u32,
) -> Vec<(String, String)> {
    let mut candidates = Vec::new();
    let other_nodes: Vec<&McpIpcNodeEntry> = existing_nodes.iter().filter(|entry| entry.pid != my_pid).collect();
    let is_free = |node: &str, pipe: &str| {
        !other_nodes
            .iter()
            .any(|entry| entry.node_name.eq_ignore_ascii_case(node) || entry.pipe_name.eq_ignore_ascii_case(pipe))
    };

    if is_free(base_node, base_pipe) {
        candidates.push((base_node.to_string(), base_pipe.to_string()));
    }
    for index in 2..=32 {
        let candidate_node = format!("{base_node}-{index}");
        let candidate_pipe = default_pipe_name_for_node(&candidate_node);
        if is_free(&candidate_node, &candidate_pipe) {
            candidates.push((candidate_node, candidate_pipe));
        }
    }
    candidates
}

fn push_log(diagnostics: &mut McpIpcServerDiagnostics, line: String) {
    const MAX_LOG_LINES: usize = 100;
    diagnostics.logs.push_back(line);
    while diagnostics.logs.len() > MAX_LOG_LINES {
        diagnostics.logs.pop_front();
    }
}

fn remove_file_ignoring_not_found(path: &PathBuf) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn home_directory() -> Option<PathBuf> {
    std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).map(PathBuf::from)
}

fn detect_ipc_client_binary() -> Option<PathBuf> {
    let sibling = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join(CLIENT_BIN_NAME)))
        .filter(|path| path.is_file());
    if sibling.is_some() {
        return sibling;
    }

    home_directory().map(|home| home.join(".dbx").join("bin").join(CLIENT_BIN_NAME)).filter(|path| path.is_file())
}

#[tauri::command]
pub async fn load_mcp_ipc_server_settings(
    state: State<'_, Arc<AppState>>,
    service: State<'_, Arc<McpIpcServerState>>,
) -> Result<McpIpcServerSettings, String> {
    if let Some(settings) = service.current_desired_config() {
        return Ok(settings);
    }
    state.storage.load_mcp_ipc_server_settings().await
}

#[tauri::command]
pub async fn save_mcp_ipc_server_settings(
    settings: McpIpcServerSettings,
    state: State<'_, Arc<AppState>>,
    service: State<'_, Arc<McpIpcServerState>>,
) -> Result<McpIpcServerStatus, String> {
    let persisted = state.storage.load_mcp_ipc_server_settings().await?;
    let previous_settings = service.current_desired_config().unwrap_or_else(|| persisted.clone());
    let node_name = if settings.enabled {
        normalize_ipc_node_name(&settings.node_name)?
    } else {
        normalize_ipc_node_name(&settings.node_name).unwrap_or_else(|_| previous_settings.node_name.clone())
    };
    let pipe_name = if settings.enabled {
        if settings.pipe_name.trim().is_empty() {
            default_pipe_name_for_node(&node_name)
        } else {
            normalize_windows_pipe_name(&settings.pipe_name)?
        }
    } else if settings.pipe_name.trim().is_empty() {
        default_pipe_name_for_node(&node_name)
    } else {
        normalize_windows_pipe_name(&settings.pipe_name).unwrap_or_else(|_| previous_settings.pipe_name.clone())
    };
    let normalized = McpIpcServerSettings { enabled: settings.enabled, node_name, pipe_name };

    if normalized.enabled {
        service.start(state.inner().clone(), &normalized).await?;
    } else {
        service.stop().await;
    }
    service.set_desired_config(Some(normalized.clone()));

    if let Err(error) = state.storage.save_mcp_ipc_server_settings(&normalized).await {
        let restore_result = if previous_settings.enabled {
            service.start(state.inner().clone(), &previous_settings).await
        } else {
            service.stop().await;
            Ok(())
        };
        service.set_desired_config(Some(previous_settings));
        if let Err(restore_error) = restore_result {
            return Err(format!(
                "{error}; additionally failed to restore the previous MCP IPC service: {restore_error}"
            ));
        }
        return Err(error);
    }

    if normalized.enabled {
        spawn_health_supervisor(state.inner().clone(), service.inner().clone());
    } else {
        service.cancel_health_supervisor();
    }

    Ok(service.status(&normalized))
}

#[tauri::command]
pub async fn mcp_ipc_server_status(
    state: State<'_, Arc<AppState>>,
    service: State<'_, Arc<McpIpcServerState>>,
) -> Result<McpIpcServerStatus, String> {
    let settings = match service.current_desired_config() {
        Some(settings) => settings,
        None => state.storage.load_mcp_ipc_server_settings().await?,
    };
    let status = service.status(&settings);
    if settings.enabled && cfg!(windows) && !status.running {
        if let Err(error) = service.start(state.inner().clone(), &settings).await {
            service.record_error(format!("automatic restart failed: {error}"));
        }
    }
    Ok(service.status(&settings))
}

pub async fn start_if_enabled(state: Arc<AppState>, service: Arc<McpIpcServerState>) {
    match state.storage.load_mcp_ipc_server_settings().await {
        Ok(settings) if settings.enabled => {
            if let Err(error) = service.start_with_auto_fallback(state.clone(), &settings).await {
                log::warn!("Failed to restore MCP IPC service: {error}");
                service.record_error(format!("failed to restore MCP IPC service: {error}"));
                service.set_desired_config(Some(settings));
            }
            if cfg!(windows) {
                spawn_health_supervisor(state, service);
            }
        }
        Ok(settings) => {
            service.set_desired_config(Some(settings));
            service.remove_node_registry_entry();
            service.remove_pipe_file_if_owned(None);
        }
        Err(error) => log::warn!("Failed to load MCP IPC settings: {error}"),
    }
}

fn spawn_health_supervisor(state: Arc<AppState>, service: Arc<McpIpcServerState>) {
    let Some((supervisor_id, cancellation)) = service.claim_health_supervisor() else {
        return;
    };
    tauri::async_runtime::spawn(async move {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => break,
                _ = tokio::time::sleep(std::time::Duration::from_secs(15)) => {}
            }
            let settings = match service.current_desired_config() {
                Some(settings) => settings,
                None => match state.storage.load_mcp_ipc_server_settings().await {
                    Ok(settings) => settings,
                    Err(error) => {
                        service.record_error(format!("MCP IPC health supervisor could not load settings: {error}"));
                        continue;
                    }
                },
            };
            if !settings.enabled {
                break;
            }
            if !service.status(&settings).running {
                if let Err(error) = service.start(state.clone(), &settings).await {
                    service.record_error(format!("automatic restart failed: {error}"));
                }
            }
        }
        service.release_health_supervisor(supervisor_id);
    });
}

#[cfg(test)]
mod tests {
    use super::{build_collision_free_candidates, McpIpcServerState};
    use dbx_core::storage::{McpIpcServerSettings, DEFAULT_MCP_IPC_NODE_NAME, DEFAULT_MCP_IPC_PIPE_NAME};
    use dbx_mcp::McpIpcNodeEntry;

    #[test]
    fn cancelled_supervisor_cannot_clear_a_replacement() {
        let service = McpIpcServerState::new_with_nodes_dir(std::env::temp_dir(), None);
        let (first_id, _) = service.claim_health_supervisor().expect("first supervisor");
        service.cancel_health_supervisor();
        let (second_id, _) = service.claim_health_supervisor().expect("replacement supervisor");

        service.release_health_supervisor(first_id);
        assert_ne!(first_id, second_id);
        assert!(service.claim_health_supervisor().is_none());
    }

    #[test]
    fn writes_and_cleans_up_pipe_discovery_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let nodes_dir = dir.path().join("nodes");
        let service = McpIpcServerState::new_with_nodes_dir(dir.path().to_path_buf(), Some(nodes_dir.clone()));
        service.write_pipe_file(DEFAULT_MCP_IPC_PIPE_NAME).expect("write pipe file");
        service.write_node_registry_entry("prod", r"\\.\pipe\dbx-mcp-prod").expect("write node entry");
        let written = std::fs::read_to_string(service.pipe_file_path()).expect("read pipe file");
        assert_eq!(written, DEFAULT_MCP_IPC_PIPE_NAME);
        assert!(service.node_registry_path().expect("node registry path").is_file());

        let status = service.status(&McpIpcServerSettings {
            enabled: true,
            node_name: DEFAULT_MCP_IPC_NODE_NAME.to_string(),
            pipe_name: DEFAULT_MCP_IPC_PIPE_NAME.to_string(),
        });
        assert_eq!(status.supported, cfg!(windows));
        assert!(status.enabled);
        assert!(!status.running);
        assert_eq!(status.node_name.as_deref(), Some(DEFAULT_MCP_IPC_NODE_NAME));
        assert_eq!(status.pipe_name.as_deref(), Some(DEFAULT_MCP_IPC_PIPE_NAME));

        drop(service);
        assert!(!dir.path().join(dbx_mcp::MCP_IPC_PIPE_FILE_NAME).exists());
        assert!(!nodes_dir.join(format!("node-{}.json", std::process::id())).exists());
    }

    #[test]
    fn notify_policy_changed_signals_ipc_subscribers() {
        let service = McpIpcServerState::new_with_nodes_dir(std::env::temp_dir(), None);
        let mut rx = service.change_notifier.subscribe();
        service.notify_policy_changed();
        assert!(rx.try_recv().is_ok());
    }

    #[test]
    fn collision_free_candidates_skip_other_live_nodes() {
        let existing = vec![McpIpcNodeEntry {
            node_name: "default".to_string(),
            pipe_name: DEFAULT_MCP_IPC_PIPE_NAME.to_string(),
            pid: 999999,
            data_dir: "C:\\dbx".to_string(),
            started_at: "2026-01-01T00:00:00Z".to_string(),
        }];
        let candidates = build_collision_free_candidates("default", DEFAULT_MCP_IPC_PIPE_NAME, &existing, 12345);
        assert_eq!(candidates[0], ("default-2".to_string(), r"\\.\pipe\dbx-mcp-default-2".to_string()));
    }
}
