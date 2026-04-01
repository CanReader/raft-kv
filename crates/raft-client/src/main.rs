use std::time::Duration;

use clap::{Parser, Subcommand};
use tonic::transport::Channel;
use tracing_subscriber::EnvFilter;

use raft_transport::proto::client_service_client::ClientServiceClient;
use raft_transport::proto::*;

#[derive(Parser)]
#[command(
    name = "raft-kv-client",
    about = "CLI client for the Raft distributed key-value store"
)]
struct Cli {
    /// Comma-separated list of node addresses
    #[arg(
        short,
        long,
        default_value = "http://127.0.0.1:50051,http://127.0.0.1:50052,http://127.0.0.1:50053"
    )]
    cluster: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Get the value for a key
    Get {
        key: String,
    },
    /// Set a key-value pair
    Put {
        key: String,
        value: String,
    },
    /// Delete a key
    Delete {
        key: String,
    },
    /// Show cluster status
    Status,
    /// Run an interactive benchmark
    Bench {
        /// Number of operations
        #[arg(short, long, default_value = "1000")]
        count: u64,
    },
}

struct Client {
    addresses: Vec<String>,
}

impl Client {
    fn new(cluster: &str) -> Self {
        let addresses: Vec<String> = cluster.split(',').map(|s| s.trim().to_string()).collect();
        Self { addresses }
    }

    async fn connect(&self, addr: &str) -> anyhow::Result<ClientServiceClient<Channel>> {
        let endpoint = Channel::from_shared(addr.to_string())?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(10));
        let channel = endpoint.connect().await?;
        Ok(ClientServiceClient::new(channel))
    }

    /// Try each node in the cluster until one succeeds.
    /// If we get a "not leader" hint, try that node directly.
    async fn with_leader<F, T>(&self, mut op: F) -> anyhow::Result<T>
    where
        F: FnMut(ClientServiceClient<Channel>) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<T, tonic::Status>> + Send>,
        >,
    {
        let mut tried = std::collections::HashSet::new();
        let mut addrs_to_try: Vec<String> = self.addresses.clone();

        for _ in 0..self.addresses.len() * 2 {
            for addr in &addrs_to_try.clone() {
                if tried.contains(addr) {
                    continue;
                }
                tried.insert(addr.clone());

                match self.connect(addr).await {
                    Ok(client) => match op(client).await {
                        Ok(result) => return Ok(result),
                        Err(status) => {
                            let msg = status.message().to_string();
                            if msg.contains("leader_hint=") {
                                // Extract leader hint and retry
                                if let Some(hint) = msg.split("leader_hint=").nth(1) {
                                    let hint = hint.trim();
                                    if !hint.is_empty() {
                                        // The hint is a node ID, find its address
                                        // For now, just try the next node
                                        eprintln!("Redirected to leader (node {})", hint);
                                    }
                                }
                                continue;
                            }
                            eprintln!("Error from {}: {}", addr, msg);
                            continue;
                        }
                    },
                    Err(e) => {
                        eprintln!("Cannot connect to {}: {}", addr, e);
                        continue;
                    }
                }
            }
        }

        anyhow::bail!("Could not reach any node in the cluster")
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    let client = Client::new(&cli.cluster);

    match cli.command {
        Commands::Get { key } => {
            let k = key.clone();
            let resp = client
                .with_leader(move |mut c| {
                    let k = k.clone();
                    Box::pin(async move {
                        c.get(GetRequest { key: k }).await.map(|r| r.into_inner())
                    })
                })
                .await?;

            if resp.found {
                let value = String::from_utf8_lossy(&resp.value);
                println!("{}", value);
            } else {
                println!("(not found)");
            }
        }
        Commands::Put { key, value } => {
            let k = key.clone();
            let v = value.clone();
            let resp = client
                .with_leader(move |mut c| {
                    let k = k.clone();
                    let v = v.clone();
                    Box::pin(async move {
                        c.put(PutRequest {
                            key: k,
                            value: v.into_bytes(),
                        })
                        .await
                        .map(|r| r.into_inner())
                    })
                })
                .await?;

            if resp.success {
                println!("OK");
            } else {
                println!("FAILED");
            }
        }
        Commands::Delete { key } => {
            let k = key.clone();
            let resp = client
                .with_leader(move |mut c| {
                    let k = k.clone();
                    Box::pin(async move {
                        c.delete(DeleteRequest { key: k })
                            .await
                            .map(|r| r.into_inner())
                    })
                })
                .await?;

            if resp.success {
                println!("OK");
            } else {
                println!("FAILED");
            }
        }
        Commands::Status => {
            for addr in &client.addresses {
                match client.connect(addr).await {
                    Ok(mut c) => {
                        match c
                            .cluster_status(ClusterStatusRequest {})
                            .await
                        {
                            Ok(resp) => {
                                let resp = resp.into_inner();
                                println!("Node at {}:", addr);
                                println!("  Leader: {}", resp.leader_id);
                                println!("  Term: {}", resp.current_term);
                                println!("  Commit Index: {}", resp.commit_index);
                                for node in &resp.nodes {
                                    println!(
                                        "  Node {} ({}): {} last_index={}",
                                        node.id, node.address, node.role, node.last_log_index
                                    );
                                }
                                println!();
                            }
                            Err(e) => {
                                println!("Node at {}: error - {}", addr, e.message());
                            }
                        }
                    }
                    Err(e) => {
                        println!("Node at {}: unreachable - {}", addr, e);
                    }
                }
            }
        }
        Commands::Bench { count } => {
            println!("Running benchmark: {} operations", count);
            let start = std::time::Instant::now();
            let mut success = 0u64;
            let mut errors = 0u64;

            for i in 0..count {
                let key = format!("bench-key-{}", i);
                let value = format!("bench-value-{}", i);
                let k = key.clone();
                let v = value.clone();
                match client
                    .with_leader(move |mut c| {
                        let k = k.clone();
                        let v = v.clone();
                        Box::pin(async move {
                            c.put(PutRequest {
                                key: k,
                                value: v.into_bytes(),
                            })
                            .await
                            .map(|r| r.into_inner())
                        })
                    })
                    .await
                {
                    Ok(_) => success += 1,
                    Err(_) => errors += 1,
                }

                if (i + 1) % 100 == 0 {
                    println!("  ... {}/{}", i + 1, count);
                }
            }

            let elapsed = start.elapsed();
            let ops_per_sec = success as f64 / elapsed.as_secs_f64();
            println!("\nResults:");
            println!("  Total: {} ops in {:.2?}", count, elapsed);
            println!("  Success: {}, Errors: {}", success, errors);
            println!("  Throughput: {:.0} ops/sec", ops_per_sec);
        }
    }

    Ok(())
}
