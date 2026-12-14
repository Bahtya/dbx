pub mod router;

use std::{
    env, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

pub use router::{
    default_nodes_dir, discover_live_nodes, list_aggregated_tools_for_cli, list_nodes_summary, normalize_node_name,
    probe_all_nodes, resolve_node_pipe_name, run_multi_node_router, McpIpcNodeEntry, RouterConfig,
    DEFAULT_IPC_NODE_NAME,
};

pub const DEFAULT_PIPE_NAME: &str = r"\\.\pipe\dbx-mcp";
pub const WINDOWS_PIPE_PREFIX: &str = r"\\.\pipe\";
pub const PIPE_DISCOVERY_FILE: &str = "mcp-ipc-pipe";
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 3000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientMode {
    Bridge,
    Check,
    ListTools { json: bool },
    ListNodes { json: bool },
    Help,
    Version,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    pub pipe_override: Option<String>,
    pub node_override: Option<String>,
    pub default_node: Option<String>,
    pub nodes_dir_override: Option<PathBuf>,
    pub data_dir_override: Option<PathBuf>,
    pub connect_timeout: Duration,
    pub mode: ClientMode,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            pipe_override: None,
            node_override: None,
            default_node: None,
            nodes_dir_override: None,
            data_dir_override: None,
            connect_timeout: Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS),
            mode: ClientMode::Bridge,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeToolInfo {
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerProbeResult {
    pub pipe_name: String,
    pub protocol_version: Option<String>,
    pub server_name: Option<String>,
    pub server_version: Option<String>,
    pub tools: Vec<ProbeToolInfo>,
}

pub fn usage_text() -> &'static str {
    "DBX MCP IPC Client (Windows Named Pipe <-> MCP stdio multi-node router)\n\
     \n\
     Usage:\n\
       dbx-mcp-ipc-client [OPTIONS]\n\
     \n\
     Options:\n\
       --node <name>                 Pin client to one running DBX node name (direct passthrough)\n\
       --default-node <name>         Default DBX node name in multi-node router mode\n\
       --nodes-dir <path>            Override shared DBX IPC node registry directory\n\
       --pipe <name>                 Override Named Pipe path or name (direct passthrough)\n\
       --data-dir <path>             Override DBX data directory used for legacy pipe discovery\n\
       --connect-timeout-ms <ms>     Retry budget when pipe is temporarily busy (default: 3000)\n\
       --list-nodes                  List all currently running DBX IPC nodes\n\
       --check                       Connect, initialize MCP session(s), and print summary\n\
       --list-tools                  Connect and list tools exposed by the DBX IPC router/server\n\
       --json                        Output --list-tools or --list-nodes as JSON\n\
       -V, --version                 Print version and exit\n\
       -h, --help                    Print this help and exit\n\
     \n\
     Environment:\n\
       DBX_MCP_IPC_NODE              Pin client to a specific DBX node name\n\
       DBX_MCP_IPC_DEFAULT_NODE      Default DBX node name in multi-node router mode\n\
       DBX_MCP_IPC_NODES_DIR         Override DBX IPC node registry directory\n\
       DBX_MCP_IPC_PIPE              Override Named Pipe path or name\n\
       DBX_DATA_DIR                  Override DBX data directory for pipe discovery"
}

pub fn parse_args<I, S>(args: I) -> Result<ClientConfig, String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut config = ClientConfig::default();
    let mut check = false;
    let mut list_tools = false;
    let mut list_nodes = false;
    let mut json_output = false;
    let mut iter = args.into_iter().map(Into::into);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                config.mode = ClientMode::Help;
                return Ok(config);
            }
            "-V" | "--version" => {
                config.mode = ClientMode::Version;
                return Ok(config);
            }
            "--check" => check = true,
            "--list-tools" => list_tools = true,
            "--list-nodes" => list_nodes = true,
            "--json" => json_output = true,
            "--node" => {
                let value = iter.next().ok_or_else(|| "missing value for --node".to_string())?;
                config.node_override = Some(value);
            }
            "--default-node" => {
                let value = iter.next().ok_or_else(|| "missing value for --default-node".to_string())?;
                config.default_node = Some(value);
            }
            "--nodes-dir" => {
                let value = iter.next().ok_or_else(|| "missing value for --nodes-dir".to_string())?;
                config.nodes_dir_override = Some(PathBuf::from(value));
            }
            "--pipe" => {
                let value = iter.next().ok_or_else(|| "missing value for --pipe".to_string())?;
                config.pipe_override = Some(value);
            }
            "--data-dir" => {
                let value = iter.next().ok_or_else(|| "missing value for --data-dir".to_string())?;
                config.data_dir_override = Some(PathBuf::from(value));
            }
            "--connect-timeout-ms" => {
                let value = iter.next().ok_or_else(|| "missing value for --connect-timeout-ms".to_string())?;
                let ms = value.parse::<u64>().map_err(|_| format!("invalid --connect-timeout-ms value: {value}"))?;
                config.connect_timeout = Duration::from_millis(ms);
            }
            _ => {
                if let Some(value) = arg.strip_prefix("--node=") {
                    config.node_override = Some(value.to_string());
                } else if let Some(value) = arg.strip_prefix("--default-node=") {
                    config.default_node = Some(value.to_string());
                } else if let Some(value) = arg.strip_prefix("--nodes-dir=") {
                    config.nodes_dir_override = Some(PathBuf::from(value));
                } else if let Some(value) = arg.strip_prefix("--pipe=") {
                    config.pipe_override = Some(value.to_string());
                } else if let Some(value) = arg.strip_prefix("--data-dir=") {
                    config.data_dir_override = Some(PathBuf::from(value));
                } else if let Some(value) = arg.strip_prefix("--connect-timeout-ms=") {
                    let ms =
                        value.parse::<u64>().map_err(|_| format!("invalid --connect-timeout-ms value: {value}"))?;
                    config.connect_timeout = Duration::from_millis(ms);
                } else {
                    return Err(format!("unknown argument: {arg}\n\n{}", usage_text()));
                }
            }
        }
    }

    let mode_count = u8::from(check) + u8::from(list_tools) + u8::from(list_nodes);
    if mode_count > 1 {
        return Err("cannot combine --check, --list-tools, and --list-nodes".to_string());
    }
    if json_output && !list_tools && !list_nodes {
        return Err("--json can only be used together with --list-tools or --list-nodes".to_string());
    }

    config.mode = if check {
        ClientMode::Check
    } else if list_tools {
        ClientMode::ListTools { json: json_output }
    } else if list_nodes {
        ClientMode::ListNodes { json: json_output }
    } else {
        ClientMode::Bridge
    };
    Ok(config)
}

pub fn normalize_pipe_name(raw: &str) -> Result<String, String> {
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

pub fn default_app_data_dir() -> Option<PathBuf> {
    if let Some(path) = env::var_os("DBX_DATA_DIR").filter(|value| !value.is_empty()) {
        return Some(PathBuf::from(path));
    }
    dirs::data_dir().map(|base| base.join("com.dbx.app"))
}

pub fn resolve_pipe_name(
    pipe_override: Option<&str>,
    env_pipe: Option<&str>,
    data_dir_override: Option<&Path>,
) -> Result<String, String> {
    if let Some(raw) = pipe_override.map(str::trim).filter(|value| !value.is_empty()) {
        return normalize_pipe_name(raw);
    }
    if let Some(raw) = env_pipe.map(str::trim).filter(|value| !value.is_empty()) {
        return normalize_pipe_name(raw);
    }

    let data_dir = data_dir_override.map(PathBuf::from).or_else(default_app_data_dir);
    if let Some(dir) = data_dir {
        let discovery_path = dir.join(PIPE_DISCOVERY_FILE);
        if let Ok(content) = fs::read_to_string(&discovery_path) {
            let trimmed = content.trim();
            if !trimmed.is_empty() {
                return normalize_pipe_name(trimmed);
            }
        }
    }

    Ok(DEFAULT_PIPE_NAME.to_string())
}

#[cfg(windows)]
pub async fn connect_named_pipe(
    pipe_name: &str,
    timeout: Duration,
) -> Result<tokio::net::windows::named_pipe::NamedPipeClient, String> {
    use tokio::net::windows::named_pipe::ClientOptions;

    const ERROR_FILE_NOT_FOUND: i32 = 2;
    const ERROR_PIPE_BUSY: i32 = 231;

    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match ClientOptions::new().open(pipe_name) {
            Ok(client) => return Ok(client),
            Err(error) if error.raw_os_error() == Some(ERROR_FILE_NOT_FOUND) => {
                return Err(format!(
                    "Cannot connect to DBX MCP IPC server at {pipe_name}. Please start DBX Desktop and enable MCP IPC (Named Pipe) in Settings -> MCP."
                ));
            }
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(format!(
                        "Timed out waiting for busy DBX MCP Named Pipe {pipe_name} after {} ms.",
                        timeout.as_millis()
                    ));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(error) => {
                return Err(format!("Failed to connect to DBX MCP Named Pipe {pipe_name}: {error}"));
            }
        }
    }
}

#[cfg(not(windows))]
pub async fn connect_named_pipe(_pipe_name: &str, _timeout: Duration) -> Result<tokio::io::DuplexStream, String> {
    Err("Windows Named Pipe IPC is only supported on Windows".to_string())
}

async fn pump_and_flush<R, W>(mut reader: R, mut writer: W) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(());
        }
        writer.write_all(&buffer[..count]).await?;
        writer.flush().await?;
    }
}

/// Bridges an MCP stdio stream pair with a bidirectional IPC transport stream.
///
/// Never emits non-protocol output to `output`. Every chunk read from either
/// direction is flushed immediately to preserve JSON-RPC framing latency.
pub async fn bridge_streams<R, W, S>(input: R, mut output: W, transport: S) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (pipe_read, mut pipe_write) = tokio::io::split(transport);
    let mut stdin_to_pipe = Box::pin(pump_and_flush(input, &mut pipe_write));
    let mut pipe_to_stdout = Box::pin(pump_and_flush(pipe_read, &mut output));

    tokio::select! {
        stdin_res = &mut stdin_to_pipe => {
            stdin_res?;
            drop(stdin_to_pipe);
            // Close our write half so the server sees EOF and drains any final response.
            let _ = pipe_write.shutdown().await;
            let _ = tokio::time::timeout(Duration::from_millis(500), pipe_to_stdout).await;
            Ok(())
        }
        pipe_res = &mut pipe_to_stdout => {
            pipe_res?;
            Ok(())
        }
    }
}

async fn write_json_line<W: AsyncWrite + Unpin>(writer: &mut W, payload: &Value) -> Result<(), String> {
    let mut line = serde_json::to_vec(payload).map_err(|error| error.to_string())?;
    line.push(b'\n');
    writer.write_all(&line).await.map_err(|error| format!("failed to write MCP request: {error}"))?;
    writer.flush().await.map_err(|error| format!("failed to flush MCP request: {error}"))?;
    Ok(())
}

async fn read_json_response_for_id<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    expected_id: u64,
) -> Result<Value, String> {
    let mut line = String::new();
    loop {
        line.clear();
        let bytes =
            reader.read_line(&mut line).await.map_err(|error| format!("failed to read MCP response: {error}"))?;
        if bytes == 0 {
            return Err("DBX MCP IPC server closed the connection before responding".to_string());
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let message: Value = serde_json::from_str(trimmed)
            .map_err(|error| format!("invalid JSON-RPC response from DBX MCP IPC server: {error}"))?;
        let matches_id = message.get("id").and_then(Value::as_u64) == Some(expected_id);
        if !matches_id {
            continue;
        }
        if let Some(error) = message.get("error") {
            return Err(format!("MCP server returned error for request {expected_id}: {error}"));
        }
        return message
            .get("result")
            .cloned()
            .ok_or_else(|| format!("MCP response {expected_id} missing result field"));
    }
}

pub async fn probe_server<S>(pipe_name: &str, transport: S) -> Result<ServerProbeResult, String>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (read_half, mut write_half) = tokio::io::split(transport);
    let mut reader = BufReader::new(read_half);

    let init_request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {
                "name": "dbx-mcp-ipc-client",
                "version": env!("CARGO_PKG_VERSION")
            }
        }
    });
    write_json_line(&mut write_half, &init_request).await?;
    let init_result = read_json_response_for_id(&mut reader, 1).await?;

    let initialized_notification = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    });
    write_json_line(&mut write_half, &initialized_notification).await?;

    let mut tools = Vec::new();
    let mut next_cursor: Option<String> = None;
    let mut next_id: u64 = 2;

    loop {
        let params = match next_cursor.take() {
            Some(cursor) => json!({ "cursor": cursor }),
            None => json!({}),
        };
        let list_request = json!({
            "jsonrpc": "2.0",
            "id": next_id,
            "method": "tools/list",
            "params": params
        });
        write_json_line(&mut write_half, &list_request).await?;
        let page = read_json_response_for_id(&mut reader, next_id).await?;
        next_id += 1;

        if let Some(page_tools) = page.get("tools").and_then(Value::as_array) {
            for tool in page_tools {
                if let Some(name) = tool.get("name").and_then(Value::as_str) {
                    tools.push(ProbeToolInfo {
                        name: name.to_string(),
                        description: tool.get("description").and_then(Value::as_str).map(ToString::to_string),
                    });
                }
            }
        }

        if let Some(cursor) = page.get("nextCursor").and_then(Value::as_str).filter(|c| !c.is_empty()) {
            next_cursor = Some(cursor.to_string());
        } else {
            break;
        }
    }

    let _ = write_half.shutdown().await;

    Ok(ServerProbeResult {
        pipe_name: pipe_name.to_string(),
        protocol_version: init_result.get("protocolVersion").and_then(Value::as_str).map(ToString::to_string),
        server_name: init_result
            .get("serverInfo")
            .and_then(|info| info.get("name"))
            .and_then(Value::as_str)
            .map(ToString::to_string),
        server_version: init_result
            .get("serverInfo")
            .and_then(|info| info.get("version"))
            .and_then(Value::as_str)
            .map(ToString::to_string),
        tools,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[test]
    fn parses_cli_arguments() {
        assert_eq!(parse_args::<[&str; 0], &str>([]).unwrap(), ClientConfig::default());

        let parsed = parse_args(["--pipe", "custom-dbx", "--connect-timeout-ms=5000", "--check"]).unwrap();
        assert_eq!(parsed.pipe_override.as_deref(), Some("custom-dbx"));
        assert_eq!(parsed.connect_timeout, Duration::from_millis(5000));
        assert_eq!(parsed.mode, ClientMode::Check);

        let list = parse_args(["--list-tools", "--json", "--data-dir", r"C:\dbx-data"]).unwrap();
        assert_eq!(list.data_dir_override, Some(PathBuf::from(r"C:\dbx-data")));
        assert_eq!(list.mode, ClientMode::ListTools { json: true });

        let nodes_cmd = parse_args(["--list-nodes", "--json", "--default-node", "prod"]).unwrap();
        assert_eq!(nodes_cmd.default_node.as_deref(), Some("prod"));
        assert_eq!(nodes_cmd.mode, ClientMode::ListNodes { json: true });

        let pinned = parse_args(["--node=ssh-bastion"]).unwrap();
        assert_eq!(pinned.node_override.as_deref(), Some("ssh-bastion"));

        assert!(parse_args(["--json"]).is_err());
        assert!(parse_args(["--check", "--list-tools"]).is_err());
        assert!(parse_args(["--list-nodes", "--list-tools"]).is_err());
        assert!(parse_args(["--unknown-flag"]).is_err());
    }

    #[test]
    fn resolves_pipe_name_with_precedence() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/tmp-tests");
        fs::create_dir_all(&base).unwrap();
        let dir = tempfile::tempdir_in(&base).unwrap();
        fs::write(dir.path().join(PIPE_DISCOVERY_FILE), "from-discovery-file\n").unwrap();

        assert_eq!(
            resolve_pipe_name(Some("cli-pipe"), Some("env-pipe"), Some(dir.path())).unwrap(),
            r"\\.\pipe\cli-pipe"
        );
        assert_eq!(resolve_pipe_name(None, Some("env-pipe"), Some(dir.path())).unwrap(), r"\\.\pipe\env-pipe");
        assert_eq!(resolve_pipe_name(None, None, Some(dir.path())).unwrap(), r"\\.\pipe\from-discovery-file");

        let empty_dir = tempfile::tempdir_in(&base).unwrap();
        assert_eq!(resolve_pipe_name(None, None, Some(empty_dir.path())).unwrap(), DEFAULT_PIPE_NAME);
    }

    #[tokio::test]
    async fn bridge_streams_relays_messages_bidirectionally() {
        let (client_in_writer, client_in_reader) = tokio::io::duplex(4096);
        let (client_out_writer, mut client_out_reader) = tokio::io::duplex(4096);
        let (transport_client, transport_server) = tokio::io::duplex(4096);

        let bridge_task =
            tokio::spawn(async move { bridge_streams(client_in_reader, client_out_writer, transport_client).await });

        let server_task = tokio::spawn(async move {
            let (read_half, mut write_half) = tokio::io::split(transport_server);
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(line, "{\"jsonrpc\":\"2.0\",\"id\":1}\n");
            write_half.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n").await.unwrap();
            write_half.flush().await.unwrap();
        });

        let mut writer = client_in_writer;
        writer.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1}\n").await.unwrap();
        writer.flush().await.unwrap();

        let mut response = String::new();
        let mut out_reader = BufReader::new(&mut client_out_reader);
        out_reader.read_line(&mut response).await.unwrap();
        assert_eq!(response, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n");

        drop(writer);
        server_task.await.unwrap();
        bridge_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn probe_server_handles_paginated_tools_list() {
        let (client_stream, server_stream) = tokio::io::duplex(8192);
        let server_task = tokio::spawn(async move {
            let (read_half, mut write_half) = tokio::io::split(server_stream);
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();

            reader.read_line(&mut line).await.unwrap();
            let init: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(init["method"], "initialize");
            write_half
                .write_all(
                    br#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","serverInfo":{"name":"dbx-mcp","version":"0.6.44"}}}"#,
                )
                .await
                .unwrap();
            write_half.write_all(b"\n").await.unwrap();
            write_half.flush().await.unwrap();

            line.clear();
            reader.read_line(&mut line).await.unwrap();
            let notif: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(notif["method"], "notifications/initialized");

            line.clear();
            reader.read_line(&mut line).await.unwrap();
            write_half
                .write_all(
                    br#"{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"dbx_list_connections","description":"List connections"}],"nextCursor":"p2"}}"#,
                )
                .await
                .unwrap();
            write_half.write_all(b"\n").await.unwrap();
            write_half.flush().await.unwrap();

            line.clear();
            reader.read_line(&mut line).await.unwrap();
            let req2: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(req2["params"]["cursor"], "p2");
            write_half
                .write_all(
                    br#"{"jsonrpc":"2.0","id":3,"result":{"tools":[{"name":"dbx_ssh__exec","description":"Run SSH command"}]}}"#,
                )
                .await
                .unwrap();
            write_half.write_all(b"\n").await.unwrap();
            write_half.flush().await.unwrap();
        });

        let result = probe_server(DEFAULT_PIPE_NAME, client_stream).await.unwrap();
        server_task.await.unwrap();

        assert_eq!(result.server_name.as_deref(), Some("dbx-mcp"));
        assert_eq!(result.server_version.as_deref(), Some("0.6.44"));
        assert_eq!(result.tools.len(), 2);
        assert_eq!(result.tools[0].name, "dbx_list_connections");
        assert_eq!(result.tools[1].name, "dbx_ssh__exec");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn missing_windows_named_pipe_fails_fast_with_clear_message() {
        let pipe_name = format!(r"\\.\pipe\dbx-mcp-missing-{}", uuid::Uuid::new_v4().simple());
        let error = connect_named_pipe(&pipe_name, Duration::from_secs(2)).await.unwrap_err();
        assert!(error.contains("start DBX Desktop"));
        assert!(error.contains(&pipe_name));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn connects_and_bridges_over_real_windows_named_pipe() {
        use tokio::io::AsyncReadExt;
        use tokio::net::windows::named_pipe::ServerOptions;

        let pipe_name = format!(r"\\.\pipe\dbx-mcp-client-test-{}", uuid::Uuid::new_v4().simple());
        let server =
            ServerOptions::new().first_pipe_instance(true).reject_remote_clients(true).create(&pipe_name).unwrap();

        let server_task = tokio::spawn(async move {
            server.connect().await.unwrap();
            let (read_half, mut write_half) = tokio::io::split(server);
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert!(line.contains("initialize"));
            write_half
                .write_all(
                    br#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","serverInfo":{"name":"dbx-desktop","version":"0.6.44"}}}"#,
                )
                .await
                .unwrap();
            write_half.write_all(b"\n").await.unwrap();
            write_half.flush().await.unwrap();

            line.clear();
            reader.read_line(&mut line).await.unwrap();
            line.clear();
            reader.read_line(&mut line).await.unwrap();
            write_half
                .write_all(
                    br#"{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"dbx_list_connections","description":"List connections"}]}}"#,
                )
                .await
                .unwrap();
            write_half.write_all(b"\n").await.unwrap();
            write_half.flush().await.unwrap();

            let mut rest = String::new();
            let _ = reader.read_to_string(&mut rest).await;
        });

        let client_pipe = connect_named_pipe(&pipe_name, Duration::from_secs(2)).await.unwrap();
        let probe = probe_server(&pipe_name, client_pipe).await.unwrap();
        server_task.await.unwrap();

        assert_eq!(probe.server_name.as_deref(), Some("dbx-desktop"));
        assert_eq!(probe.tools.len(), 1);
        assert_eq!(probe.tools[0].name, "dbx_list_connections");
    }
}
