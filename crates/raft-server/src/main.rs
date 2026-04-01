mod config;
mod server;

use std::path::PathBuf;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use config::NodeConfig;
use server::RaftServer;

#[derive(Parser)]
#[command(
    name = "raft-kv-server",
    about = "Distributed key-value store with Raft consensus"
)]
struct Cli {
    /// Path to the node configuration file (TOML)
    #[arg(short, long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize structured logging
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,raft_core=debug,raft_server=debug")),
        )
        .with_target(true)
        .with_thread_ids(true)
        .init();

    let cli = Cli::parse();
    let config_str = std::fs::read_to_string(&cli.config)?;
    let config: NodeConfig = toml::from_str(&config_str)?;

    RaftServer::start(config).await
}
