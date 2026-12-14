use std::env;
use std::process;

use dbx_mcp_ipc_client::{
    bridge_streams, connect_named_pipe, default_nodes_dir, list_aggregated_tools_for_cli, list_nodes_summary,
    normalize_pipe_name, parse_args, probe_all_nodes, probe_server, resolve_node_pipe_name, run_multi_node_router,
    usage_text, ClientMode, RouterConfig,
};

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("Error: {error}");
        process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    let config = parse_args(env::args().skip(1))?;
    match config.mode {
        ClientMode::Help => {
            println!("{}", usage_text());
            return Ok(());
        }
        ClientMode::Version => {
            println!("dbx-mcp-ipc-client {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        _ => {}
    }

    let nodes_dir = config.nodes_dir_override.clone().or_else(default_nodes_dir);
    let env_pipe = env::var("DBX_MCP_IPC_PIPE").ok().filter(|v| !v.trim().is_empty());
    let env_node = env::var("DBX_MCP_IPC_NODE").ok().filter(|v| !v.trim().is_empty());
    let default_node = config
        .default_node
        .clone()
        .or_else(|| env::var("DBX_MCP_IPC_DEFAULT_NODE").ok().filter(|v| !v.trim().is_empty()));

    let direct_pipe = if let Some(raw_pipe) = config.pipe_override.as_deref().or(env_pipe.as_deref()) {
        Some(normalize_pipe_name(raw_pipe)?)
    } else if let Some(raw_node) = config.node_override.as_deref().or(env_node.as_deref()) {
        Some(resolve_node_pipe_name(raw_node, nodes_dir.as_deref(), config.data_dir_override.as_deref())?)
    } else {
        None
    };

    if let Some(pipe_name) = direct_pipe {
        return run_direct_pipe_mode(&pipe_name, config.connect_timeout, config.mode).await;
    }

    let router_config = RouterConfig {
        nodes_dir,
        data_dir: config.data_dir_override,
        default_node,
        connect_timeout: config.connect_timeout,
        ..RouterConfig::default()
    };

    match config.mode {
        ClientMode::ListNodes { json } => {
            let nodes = list_nodes_summary(&router_config).await;
            if json {
                let output = serde_json::to_string_pretty(&nodes).map_err(|error| error.to_string())?;
                println!("{output}");
            } else if nodes.is_empty() {
                println!("No active DBX MCP IPC nodes found.");
            } else {
                for node in &nodes {
                    println!("{}\t{}\tpid={}", node.node_name, node.pipe_name, node.pid);
                }
            }
            Ok(())
        }
        ClientMode::Bridge => {
            let stdin = tokio::io::stdin();
            let stdout = tokio::io::stdout();
            tokio::select! {
                result = run_multi_node_router(stdin, stdout, router_config) => result,
                _ = tokio::signal::ctrl_c() => Ok(()),
            }
        }
        ClientMode::Check => {
            let results = probe_all_nodes(&router_config).await?;
            for result in results {
                println!(
                    "Connected to {} ({}) via {} [protocol: {}, tools: {}]",
                    result.server_name.as_deref().unwrap_or("dbx-mcp"),
                    result.server_version.as_deref().unwrap_or("unknown"),
                    result.pipe_name,
                    result.protocol_version.as_deref().unwrap_or("unknown"),
                    result.tools.len()
                );
            }
            Ok(())
        }
        ClientMode::ListTools { json } => {
            let tools = list_aggregated_tools_for_cli(&router_config).await?;
            if json {
                let output = serde_json::to_string_pretty(&tools).map_err(|error| error.to_string())?;
                println!("{output}");
            } else {
                for tool in &tools {
                    match tool.description.as_deref() {
                        Some(desc) if !desc.is_empty() => println!("{}\t{}", tool.name, desc),
                        _ => println!("{}", tool.name),
                    }
                }
            }
            Ok(())
        }
        ClientMode::Help | ClientMode::Version => unreachable!(),
    }
}

async fn run_direct_pipe_mode(
    pipe_name: &str,
    connect_timeout: std::time::Duration,
    mode: ClientMode,
) -> Result<(), String> {
    let pipe = connect_named_pipe(pipe_name, connect_timeout).await?;

    match mode {
        ClientMode::Bridge => {
            let stdin = tokio::io::stdin();
            let stdout = tokio::io::stdout();
            tokio::select! {
                result = bridge_streams(stdin, stdout, pipe) => {
                    result.map_err(|error| format!("IPC bridge failed on {pipe_name}: {error}"))
                }
                _ = tokio::signal::ctrl_c() => Ok(()),
            }
        }
        ClientMode::Check => {
            let result = probe_server(pipe_name, pipe).await?;
            println!(
                "Connected to {} ({}) via {} [protocol: {}, tools: {}]",
                result.server_name.as_deref().unwrap_or("dbx-mcp"),
                result.server_version.as_deref().unwrap_or("unknown"),
                result.pipe_name,
                result.protocol_version.as_deref().unwrap_or("unknown"),
                result.tools.len()
            );
            Ok(())
        }
        ClientMode::ListTools { json } => {
            let result = probe_server(pipe_name, pipe).await?;
            if json {
                let output = serde_json::to_string_pretty(&result.tools).map_err(|error| error.to_string())?;
                println!("{output}");
            } else {
                for tool in &result.tools {
                    match tool.description.as_deref() {
                        Some(desc) if !desc.is_empty() => println!("{}\t{}", tool.name, desc),
                        _ => println!("{}", tool.name),
                    }
                }
            }
            Ok(())
        }
        ClientMode::ListNodes { .. } => unreachable!(),
        ClientMode::Help | ClientMode::Version => unreachable!(),
    }
}
