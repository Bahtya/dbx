#![cfg(windows)]

use std::sync::Arc;
use std::time::Duration;

use dbx_core::{models::connection::ConnectionConfig, storage::Storage};
use dbx_mcp::{serve_named_pipe_with_shutdown, DbxBackend, LocalBackend};
use rmcp::{model::CallToolRequestParams, ServiceExt};
use serde_json::json;
use tempfile::tempdir;
use tokio::net::windows::named_pipe::ClientOptions;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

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

    let backend: Arc<dyn DbxBackend> =
        Arc::new(LocalBackend::open(&db_path).await.expect("open local backend"));
    let pipe_name = format!(r"\\.\pipe\dbx-mcp-test-{}", Uuid::new_v4().simple());
    let shutdown = CancellationToken::new();

    let server_pipe = pipe_name.clone();
    let server_shutdown = shutdown.clone();
    let server_task = tokio::spawn(async move {
        serve_named_pipe_with_shutdown(backend, server_pipe, server_shutdown).await
    });

    let pipe_a = open_pipe_client_with_retry(&pipe_name).await;
    let pipe_b = open_pipe_client_with_retry(&pipe_name).await;

    let (client_a, client_b) = tokio::join!(
        async { ().serve(pipe_a).await.expect("initialize first pipe client") },
        async { ().serve(pipe_b).await.expect("initialize second pipe client") }
    );

    let (tools_a, tools_b) = tokio::join!(
        client_a.peer().list_tools(None),
        client_b.peer().list_tools(None)
    );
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
