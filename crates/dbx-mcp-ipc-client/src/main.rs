use std::env;
use std::process;

use dbx_mcp_ipc_client::{
    bridge_streams, connect_named_pipe, parse_args, probe_server, resolve_pipe_name, usage_text, ClientMode,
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

    let env_pipe = env::var("DBX_MCP_IPC_PIPE").ok();
    let pipe_name = resolve_pipe_name(
        config.pipe_override.as_deref(),
        env_pipe.as_deref(),
        config.data_dir_override.as_deref(),
    )?;

    let pipe = connect_named_pipe(&pipe_name, config.connect_timeout).await?;

    match config.mode {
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
            let result = probe_server(&pipe_name, pipe).await?;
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
            let result = probe_server(&pipe_name, pipe).await?;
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
        ClientMode::Help | ClientMode::Version => unreachable!(),
    }
}
