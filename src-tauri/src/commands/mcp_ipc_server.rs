use std::{
    collections::VecDeque,
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use dbx_core::{connection::AppState, storage::McpIpcServerSettings};
#[cfg(windows)]
use dbx_mcp::{bind_named_pipe, serve_named_pipe_on_first_instance_with_notifier, DbxBackend, LocalBackend};
use dbx_mcp::{normalize_windows_pipe_name, McpIpcChangeNotifier, MCP_IPC_PIPE_FILE_NAME};
use serde::Serialize;
use tauri::State;
use tokio_util::sync::CancellationToken;

const CLIENT_BIN_NAME: &str = if cfg!(windows) { "dbx-mcp-ipc-client.exe" } else { "dbx-mcp-ipc-client" };

/// Owns the optional in-process Windows Named Pipe MCP server.
/// Kept separate from `AppState` because this is desktop runtime state.
pub struct McpIpcServerState {
    data_dir: PathBuf,
    operation_lock: tokio::sync::Mutex<()>,
    server: Mutex<Option<RunningServer>>,
    diagnostics: Arc<Mutex<McpIpcServerDiagnostics>>,
    supervisor: Mutex<Option<HealthSupervisor>>,
    next_supervisor_id: AtomicU64,
    change_notifier: McpIpcChangeNotifier,
}

struct RunningServer {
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
    pub pipe_name: Option<String>,
    pub client_command: Option<String>,
    pub data_dir: String,
    pub last_error: Option<String>,
    pub recent_logs: Vec<String>,
}

impl McpIpcServerState {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            operation_lock: tokio::sync::Mutex::new(()),
            server: Mutex::new(None),
            diagnostics: Arc::new(Mutex::new(McpIpcServerDiagnostics::default())),
            supervisor: Mutex::new(None),
            next_supervisor_id: AtomicU64::new(1),
            change_notifier: McpIpcChangeNotifier::new(),
        }
    }

    pub fn notify_policy_changed(&self) {
        self.change_notifier.notify_change();
    }

    fn pipe_file_path(&self) -> PathBuf {
        self.data_dir.join(MCP_IPC_PIPE_FILE_NAME)
    }

    #[cfg(any(windows, test))]
    fn write_pipe_file(&self, pipe_name: &str) -> Result<(), String> {
        fs::create_dir_all(&self.data_dir)
            .map_err(|error| format!("failed to create MCP IPC data directory: {error}"))?;
        fs::write(self.pipe_file_path(), pipe_name)
            .map_err(|error| format!("failed to write MCP IPC discovery file: {error}"))
    }

    fn remove_pipe_file(&self) {
        let _ = remove_file_ignoring_not_found(&self.pipe_file_path());
    }

    fn status(&self, settings: &McpIpcServerSettings) -> McpIpcServerStatus {
        let mut server = self.server.lock().unwrap_or_else(|error| error.into_inner());
        let running = server.as_ref().is_some_and(|server| !server.task.inner().is_finished());
        let running_pipe = server.as_ref().filter(|_| running).map(|server| server.pipe_name.clone());
        if !running {
            *server = None;
        }
        let pipe_name = if settings.enabled {
            running_pipe.or_else(|| normalize_windows_pipe_name(&settings.pipe_name).ok())
        } else {
            None
        };
        let diagnostics = self.diagnostics.lock().unwrap_or_else(|error| error.into_inner());
        McpIpcServerStatus {
            supported: cfg!(windows),
            enabled: settings.enabled,
            running,
            pipe_name,
            client_command: detect_ipc_client_binary().map(|path| path.to_string_lossy().into_owned()),
            data_dir: self.data_dir.to_string_lossy().into_owned(),
            last_error: diagnostics.last_error.clone(),
            recent_logs: diagnostics.logs.iter().cloned().collect(),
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
        if let Some(server) = running_server {
            server.cancellation.cancel();
            let mut task = server.task;
            if tokio::time::timeout(std::time::Duration::from_secs(3), &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        self.remove_pipe_file();
    }

    async fn stop(&self) {
        let _operation = self.operation_lock.lock().await;
        self.stop_locked().await;
    }

    async fn start(&self, app_state: Arc<AppState>, settings: &McpIpcServerSettings) -> Result<(), String> {
        let _operation = self.operation_lock.lock().await;
        let pipe_name = normalize_windows_pipe_name(&settings.pipe_name)?;
        let previous_pipe = self
            .server
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .map(|server| server.pipe_name.clone());

        match self.start_with_pipe_locked(app_state.clone(), &pipe_name).await {
            Ok(()) => Ok(()),
            Err(error) => {
                if let Some(previous_pipe) = previous_pipe {
                    if let Err(restore_error) = self.start_with_pipe_locked(app_state, &previous_pipe).await {
                        return Err(format!(
                            "{error}; additionally failed to restore the previous MCP IPC service: {restore_error}"
                        ));
                    }
                }
                Err(error)
            }
        }
    }

    #[cfg(windows)]
    async fn start_with_pipe_locked(&self, app_state: Arc<AppState>, pipe_name: &str) -> Result<(), String> {
        self.stop_locked().await;
        let first_instance = bind_named_pipe(pipe_name)
            .map_err(|error| format!("failed to bind MCP Named Pipe at {pipe_name}: {error}"))?;
        if let Err(error) = self.write_pipe_file(pipe_name) {
            drop(first_instance);
            return Err(error);
        }

        let cancellation = CancellationToken::new();
        let diagnostics = self.diagnostics.clone();
        let backend: Arc<dyn DbxBackend> = Arc::new(LocalBackend::from_app_state(app_state, self.data_dir.clone()));
        let shutdown = cancellation.clone();
        let notifier = self.change_notifier.clone();
        let pipe_for_task = pipe_name.to_string();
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
        *self.server.lock().unwrap_or_else(|error| error.into_inner()) =
            Some(RunningServer { pipe_name: pipe_name.to_string(), cancellation, task });
        {
            let mut diagnostics = self.diagnostics.lock().unwrap_or_else(|error| error.into_inner());
            diagnostics.last_error = None;
            push_log(&mut diagnostics, format!("MCP IPC service started on {pipe_for_log}"));
        }
        Ok(())
    }

    #[cfg(not(windows))]
    async fn start_with_pipe_locked(&self, _app_state: Arc<AppState>, _pipe_name: &str) -> Result<(), String> {
        self.stop_locked().await;
        Err("MCP IPC Named Pipe service is only supported on Windows".to_string())
    }
}

impl Drop for McpIpcServerState {
    fn drop(&mut self) {
        if let Some(supervisor) = self.supervisor.get_mut().unwrap_or_else(|error| error.into_inner()).take() {
            supervisor.cancellation.cancel();
        }
        if let Some(server) = self.server.get_mut().unwrap_or_else(|error| error.into_inner()).take() {
            server.cancellation.cancel();
            server.task.abort();
        }
        self.remove_pipe_file();
    }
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
pub async fn load_mcp_ipc_server_settings(state: State<'_, Arc<AppState>>) -> Result<McpIpcServerSettings, String> {
    state.storage.load_mcp_ipc_server_settings().await
}

#[tauri::command]
pub async fn save_mcp_ipc_server_settings(
    settings: McpIpcServerSettings,
    state: State<'_, Arc<AppState>>,
    service: State<'_, Arc<McpIpcServerState>>,
) -> Result<McpIpcServerStatus, String> {
    let previous_settings = state.storage.load_mcp_ipc_server_settings().await?;
    let pipe_name = if settings.enabled {
        normalize_windows_pipe_name(&settings.pipe_name)?
    } else {
        normalize_windows_pipe_name(&settings.pipe_name).unwrap_or(previous_settings.pipe_name.clone())
    };
    let normalized = McpIpcServerSettings { enabled: settings.enabled, pipe_name };

    if normalized.enabled {
        service.start(state.inner().clone(), &normalized).await?;
    } else {
        service.stop().await;
    }

    if let Err(error) = state.storage.save_mcp_ipc_server_settings(&normalized).await {
        let restore_result = if previous_settings.enabled {
            service.start(state.inner().clone(), &previous_settings).await
        } else {
            service.stop().await;
            Ok(())
        };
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
    let settings = state.storage.load_mcp_ipc_server_settings().await?;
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
            if let Err(error) = service.start(state.clone(), &settings).await {
                log::warn!("Failed to restore MCP IPC service: {error}");
                service.record_error(format!("failed to restore MCP IPC service: {error}"));
            }
            if cfg!(windows) {
                spawn_health_supervisor(state, service);
            }
        }
        Ok(_) => service.remove_pipe_file(),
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
            let settings = match state.storage.load_mcp_ipc_server_settings().await {
                Ok(settings) => settings,
                Err(error) => {
                    service.record_error(format!("MCP IPC health supervisor could not load settings: {error}"));
                    continue;
                }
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
    use super::McpIpcServerState;
    use dbx_core::storage::{McpIpcServerSettings, DEFAULT_MCP_IPC_PIPE_NAME};

    #[test]
    fn cancelled_supervisor_cannot_clear_a_replacement() {
        let service = McpIpcServerState::new(std::env::temp_dir());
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
        let service = McpIpcServerState::new(dir.path().to_path_buf());
        service.write_pipe_file(DEFAULT_MCP_IPC_PIPE_NAME).expect("write pipe file");
        let written = std::fs::read_to_string(service.pipe_file_path()).expect("read pipe file");
        assert_eq!(written, DEFAULT_MCP_IPC_PIPE_NAME);

        let status =
            service.status(&McpIpcServerSettings { enabled: true, pipe_name: DEFAULT_MCP_IPC_PIPE_NAME.to_string() });
        assert_eq!(status.supported, cfg!(windows));
        assert!(status.enabled);
        assert!(!status.running);
        assert_eq!(status.pipe_name.as_deref(), Some(DEFAULT_MCP_IPC_PIPE_NAME));

        drop(service);
        assert!(!dir.path().join(dbx_mcp::MCP_IPC_PIPE_FILE_NAME).exists());
    }

    #[test]
    fn notify_policy_changed_signals_ipc_subscribers() {
        let service = McpIpcServerState::new(std::env::temp_dir());
        let mut rx = service.change_notifier.subscribe();
        service.notify_policy_changed();
        assert!(rx.try_recv().is_ok());
    }
}
