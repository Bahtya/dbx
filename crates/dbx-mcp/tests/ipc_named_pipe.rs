#![cfg(windows)]

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;

use dbx_core::{
    models::connection::ConnectionConfig,
    storage::{McpGlobalPolicy, Storage},
};
use dbx_mcp::{
    serve_named_pipe_with_shutdown, serve_named_pipe_with_shutdown_and_notifier, DbxBackend, LocalBackend,
    McpIpcChangeNotifier,
};
use rmcp::{
    model::CallToolRequestParams,
    service::{NotificationContext, RoleClient},
    ClientHandler, ServiceExt,
};
use serde_json::json;
use tempfile::tempdir;
use tokio::net::windows::named_pipe::ClientOptions;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Clone, Default)]
struct RecordingClientHandler {
    tool_changes: Arc<AtomicUsize>,
    resource_changes: Arc<AtomicUsize>,
    tool_notified: Arc<tokio::sync::Notify>,
}

impl ClientHandler for RecordingClientHandler {
    fn on_tool_list_changed(
        &self,
        _context: NotificationContext<RoleClient>,
    ) -> impl std::future::Future<Output = ()> + Send + '_ {
        async move {
            self.tool_changes.fetch_add(1, Ordering::SeqCst);
            self.tool_notified.notify_waiters();
        }
    }

    fn on_resource_list_changed(
        &self,
        _context: NotificationContext<RoleClient>,
    ) -> impl std::future::Future<Output = ()> + Send + '_ {
        async move {
            self.resource_changes.fetch_add(1, Ordering::SeqCst);
        }
    }
}

async fn open_pipe_client_with_retry(pipe_name: &str) -> tokio::net::windows::named_pipe::NamedPipeClient {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match ClientOptions::new().open(pipe_name) {
            Ok(client) => return client,
            Err(error) if matches!(error.raw_os_error(), Some(2) | Some(231)) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for Named Pipe {pipe_name}: {error}"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(error) => panic!("failed to open Named Pipe {pipe_name}: {error}"),
        }
    }
}

#[tokio::test]
async fn named_pipe_serves_concurrent_mcp_clients_and_shuts_down_cleanly() {
    let directory = tempdir().expect("temporary data directory");
    let db_path = directory.path().join("dbx.db");
    let storage = Storage::open(&db_path).await.expect("open storage");
    let connection: ConnectionConfig = serde_json::from_value(json!({
        "id": "ipc-sqlite",
        "name": "ipc-test-sqlite",
        "db_type": "sqlite",
        "host": "",
        "port": 0,
        "username": "",
        "password": "",
        "database": directory.path().join("data.sqlite").to_string_lossy(),
        "ssl": false
    }))
    .expect("minimal connection config");
    storage.save_connections(&[connection]).await.expect("save connection");
    drop(storage);

    let backend: Arc<dyn DbxBackend> = Arc::new(LocalBackend::open(&db_path).await.expect("open local backend"));
    let pipe_name = format!(r"\\.\pipe\dbx-mcp-test-{}", Uuid::new_v4().simple());
    let shutdown = CancellationToken::new();

    let server_pipe = pipe_name.clone();
    let server_shutdown = shutdown.clone();
    let server_task =
        tokio::spawn(async move { serve_named_pipe_with_shutdown(backend, server_pipe, server_shutdown).await });

    let pipe_a = open_pipe_client_with_retry(&pipe_name).await;
    let pipe_b = open_pipe_client_with_retry(&pipe_name).await;

    let (client_a, client_b) =
        tokio::join!(async { ().serve(pipe_a).await.expect("initialize first pipe client") }, async {
            ().serve(pipe_b).await.expect("initialize second pipe client")
        });

    let (tools_a, tools_b) = tokio::join!(client_a.peer().list_tools(None), client_b.peer().list_tools(None));
    let tools_a = tools_a.expect("list tools on client A");
    let tools_b = tools_b.expect("list tools on client B");
    assert!(tools_a.tools.iter().any(|tool| tool.name.as_ref() == "dbx_list_connections"));
    assert!(tools_b.tools.iter().any(|tool| tool.name.as_ref() == "dbx_list_connections"));

    let (res_a, res_b) = tokio::join!(
        client_a.peer().call_tool(CallToolRequestParams::new("dbx_list_connections")),
        client_b.peer().call_tool(CallToolRequestParams::new("dbx_list_connections"))
    );
    let text_a = res_a.expect("call on client A").content[0].as_text().expect("text A").text.clone();
    let text_b = res_b.expect("call on client B").content[0].as_text().expect("text B").text.clone();
    assert!(text_a.contains("ipc-test-sqlite"));
    assert!(text_b.contains("ipc-test-sqlite"));

    client_a.cancel().await.expect("close client A");
    client_b.cancel().await.expect("close client B");

    shutdown.cancel();
    let server_result = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server task shutdown timeout")
        .expect("join server task");
    server_result.expect("named pipe server exits cleanly");
}

#[tokio::test]
async fn named_pipe_pushes_tool_list_changed_and_reflects_updated_policy() {
    let directory = tempdir().expect("temporary data directory");
    let db_path = directory.path().join("dbx.db");
    let storage = Storage::open(&db_path).await.expect("open storage");
    let connection: ConnectionConfig = serde_json::from_value(json!({
        "id": "ipc-sqlite",
        "name": "ipc-test-sqlite",
        "db_type": "sqlite",
        "host": "",
        "port": 0,
        "username": "",
        "password": "",
        "database": directory.path().join("data.sqlite").to_string_lossy(),
        "ssl": false
    }))
    .expect("minimal connection config");
    storage.save_connections(&[connection]).await.expect("save connection");

    let backend: Arc<dyn DbxBackend> = Arc::new(LocalBackend::open(&db_path).await.expect("open local backend"));
    let pipe_name = format!(r"\\.\pipe\dbx-mcp-notify-test-{}", Uuid::new_v4().simple());
    let shutdown = CancellationToken::new();
    let notifier = McpIpcChangeNotifier::new();

    let server_pipe = pipe_name.clone();
    let server_shutdown = shutdown.clone();
    let server_notifier = notifier.clone();
    let server_task = tokio::spawn(async move {
        serve_named_pipe_with_shutdown_and_notifier(backend, server_pipe, server_shutdown, server_notifier).await
    });

    let pipe = open_pipe_client_with_retry(&pipe_name).await;
    let handler = RecordingClientHandler::default();
    let tool_changes = handler.tool_changes.clone();
    let resource_changes = handler.resource_changes.clone();
    let tool_notified = handler.tool_notified.clone();

    let client = handler.serve(pipe).await.expect("initialize pipe client with handler");
    let server_info = client.peer_info().expect("server info");
    assert_eq!(server_info.capabilities.tools.as_ref().and_then(|t| t.list_changed), Some(true));
    assert_eq!(server_info.capabilities.resources.as_ref().and_then(|r| r.list_changed), Some(true));

    let initial_tools = client.peer().list_tools(None).await.expect("list initial tools");
    assert!(initial_tools.tools.iter().any(|tool| tool.name.as_ref() == "dbx_list_connections"));
    assert!(initial_tools.tools.iter().any(|tool| tool.name.as_ref() == "dbx_describe_table"));

    storage
        .save_mcp_global_policy(&McpGlobalPolicy {
            read_only: true,
            allowed_tool_names: Some(vec!["dbx_list_connections".to_string()]),
            ..Default::default()
        })
        .await
        .expect("save restrictive MCP policy");
    notifier.notify_change();

    tokio::time::timeout(Duration::from_secs(3), tool_notified.notified())
        .await
        .expect("expected notifications/tools/list_changed over Named Pipe");
    assert!(tool_changes.load(Ordering::SeqCst) >= 1);

    let updated_tools = client.peer().list_tools(None).await.expect("list updated tools");
    assert!(updated_tools.tools.iter().any(|tool| tool.name.as_ref() == "dbx_list_connections"));
    assert!(!updated_tools.tools.iter().any(|tool| tool.name.as_ref() == "dbx_describe_table"));
    let _ = resource_changes.load(Ordering::SeqCst);

    client.cancel().await.expect("close client");
    shutdown.cancel();
    let server_result = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server task shutdown timeout")
        .expect("join server task");
    server_result.expect("named pipe server exits cleanly");
}
