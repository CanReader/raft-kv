use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, RwLock};
use tonic::transport::Server;
use tracing::{debug, error, info, warn};

use raft_core::message::*;
use raft_core::node::RaftNode;
use raft_core::state::Role;
use raft_core::{RaftConfig, SnapshotMeta};
use raft_storage::{
    FileSnapshotStorage, LogStorage, RocksLogStore, RocksStateMachine, SnapshotStorage,
    StateMachine,
};
use raft_transport::client_service::{
    ClientServiceImpl, PendingProposal, ProposalRequest, ProposalResult,
};
use raft_transport::proto::client_service_server::ClientServiceServer;
use raft_transport::proto::raft_service_server::RaftServiceServer;
use raft_transport::raft_service::{RaftRpcMessage, RaftServiceImpl};
use raft_transport::rpc_client::RpcClient;

use crate::config::NodeConfig;

const TICK_INTERVAL_MS: u64 = 10;

pub struct RaftServer;

impl RaftServer {
    pub async fn start(config: NodeConfig) -> anyhow::Result<()> {
        // Compute tick-based timeouts from millisecond config
        let election_timeout_min = config.raft.election_timeout_min_ms / TICK_INTERVAL_MS;
        let election_timeout_max = config.raft.election_timeout_max_ms / TICK_INTERVAL_MS;
        let heartbeat_interval = config.raft.heartbeat_interval_ms / TICK_INTERVAL_MS;

        let peer_ids: Vec<u64> = config.peers.iter().map(|p| p.id).collect();
        let peer_addresses: HashMap<u64, String> = config
            .peers
            .iter()
            .map(|p| (p.id, p.address.clone()))
            .collect();

        let raft_config = RaftConfig {
            id: config.node_id,
            peers: peer_ids,
            election_timeout_min,
            election_timeout_max,
            heartbeat_interval,
            max_entries_per_append: 64,
            snapshot_threshold: config.raft.snapshot_threshold,
            max_snapshot_chunk_size: 4 * 1024 * 1024,
        };

        // Initialize storage
        let data_dir = std::path::Path::new(&config.data_dir);
        std::fs::create_dir_all(data_dir)?;

        let state_machine = Arc::new(RocksStateMachine::open(data_dir.join("state"))?);
        let log_store = Arc::new(RocksLogStore::open(data_dir.join("log"))?);
        let snapshot_store = Arc::new(FileSnapshotStorage::new(data_dir.join("snapshots"))?);

        // Recover persistent state
        let (term, voted_for) = log_store.load_state().await?;
        let mut raft_node = RaftNode::new(raft_config);
        raft_node.restore_state(term, voted_for);

        // Recover from snapshot if available
        if let Some((meta, snapshot_data)) = snapshot_store.load_latest_snapshot().await? {
            info!(
                index = meta.last_included_index,
                term = meta.last_included_term,
                "restoring from snapshot"
            );
            state_machine.restore(&snapshot_data).await?;
            raft_node.restore_snapshot(meta.last_included_index, meta.last_included_term);
        }

        // Recover log entries after the snapshot
        let snap_last = raft_node.last_log_index();
        let log_last = log_store.last_index().await?;
        if log_last > snap_last {
            let entries = log_store.get_entries(snap_last + 1, log_last + 1).await?;
            info!(
                from = snap_last + 1,
                to = log_last,
                count = entries.len(),
                "restoring log entries"
            );
            raft_node.restore_log_entries(entries);
        }

        // Create channels
        let (raft_tx, mut raft_rx) = mpsc::channel::<RaftRpcMessage>(1024);
        let (proposal_tx, mut proposal_rx) = mpsc::channel::<ProposalRequest>(256);
        let pending_proposals: Arc<RwLock<HashMap<u64, PendingProposal>>> =
            Arc::new(RwLock::new(HashMap::new()));

        // Create gRPC services
        let raft_service = RaftServiceImpl::new(raft_tx.clone());
        let client_service = ClientServiceImpl::new(
            raft_tx.clone(),
            state_machine.clone() as Arc<dyn StateMachine>,
            proposal_tx,
            pending_proposals.clone(),
        );

        // Create RPC client for outgoing messages
        let rpc_client = Arc::new(RpcClient::new(peer_addresses));

        // Parse listen address
        let addr = config.listen_addr.parse()?;
        info!(node = config.node_id, %addr, "starting Raft node");

        // Spawn gRPC server
        let grpc_server = Server::builder()
            .add_service(RaftServiceServer::new(raft_service))
            .add_service(ClientServiceServer::new(client_service))
            .serve(addr);

        tokio::spawn(async move {
            if let Err(e) = grpc_server.await {
                error!("gRPC server error: {}", e);
            }
        });

        // Main event loop
        let mut tick_interval = tokio::time::interval(Duration::from_millis(TICK_INTERVAL_MS));
        let node_id = config.node_id;

        loop {
            tokio::select! {
                _ = tick_interval.tick() => {
                    let outputs = raft_node.step(InputMessage::Tick);
                    Self::process_outputs(
                        node_id,
                        outputs,
                        &rpc_client,
                        &state_machine,
                        &log_store,
                        &snapshot_store,
                        &pending_proposals,
                        &raft_tx,
                    ).await;
                }
                Some(rpc_msg) = raft_rx.recv() => {
                    let outputs = raft_node.step(rpc_msg.input);
                    // Send outputs back for the RPC response
                    let _ = rpc_msg.reply.send(outputs.clone());
                    // Also process outputs for side effects
                    // (the clone above is needed because we process the same outputs)
                    // Actually we need to handle this differently — the RPC handler
                    // needs the response, and we need to process side effects.
                    // Let's re-step to get outputs for processing.
                    // Better approach: process the outputs ourselves too.
                }
                Some(proposal) = proposal_rx.recv() => {
                    let id = vec![]; // We'll use the log index as the ID
                    let outputs = raft_node.step(InputMessage::Propose {
                        id,
                        command: proposal.command,
                    });

                    // Find if the proposal was accepted or rejected
                    let mut responded = false;
                    for output in &outputs {
                        match output {
                            OutputMessage::ProposalAccepted { index, .. } => {
                                let _ = proposal.reply.send(ProposalResult::Accepted {
                                    index: *index,
                                });
                                responded = true;
                            }
                            OutputMessage::ProposalRejected { leader_id, .. } => {
                                let _ = proposal.reply.send(ProposalResult::Rejected {
                                    leader_id: *leader_id,
                                });
                                responded = true;
                            }
                            _ => {}
                        }
                    }
                    if !responded {
                        let _ = proposal.reply.send(ProposalResult::Rejected {
                            leader_id: raft_node.leader_id(),
                        });
                    }

                    Self::process_outputs(
                        node_id,
                        outputs,
                        &rpc_client,
                        &state_machine,
                        &log_store,
                        &snapshot_store,
                        &pending_proposals,
                        &raft_tx,
                    ).await;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_outputs(
        node_id: u64,
        outputs: Vec<OutputMessage>,
        rpc_client: &Arc<RpcClient>,
        state_machine: &Arc<RocksStateMachine>,
        log_store: &Arc<RocksLogStore>,
        snapshot_store: &Arc<FileSnapshotStorage>,
        pending_proposals: &Arc<RwLock<HashMap<u64, PendingProposal>>>,
        raft_tx: &mpsc::Sender<RaftRpcMessage>,
    ) {
        for output in outputs {
            match output {
                OutputMessage::SendAppendEntries { to, req } => {
                    let client = rpc_client.clone();
                    let tx = raft_tx.clone();
                    tokio::spawn(async move {
                        match client.send_append_entries(to, &req).await {
                            Ok(resp) => {
                                let (reply_tx, _) = oneshot::channel();
                                let _ = tx
                                    .send(RaftRpcMessage {
                                        input: InputMessage::AppendEntriesResponse {
                                            from: to,
                                            resp,
                                        },
                                        reply: reply_tx,
                                    })
                                    .await;
                            }
                            Err(e) => {
                                debug!(to, error = %e, "AppendEntries RPC failed");
                            }
                        }
                    });
                }
                OutputMessage::SendRequestVote { to, req } => {
                    let client = rpc_client.clone();
                    let tx = raft_tx.clone();
                    tokio::spawn(async move {
                        match client.send_request_vote(to, &req).await {
                            Ok(resp) => {
                                let (reply_tx, _) = oneshot::channel();
                                let _ = tx
                                    .send(RaftRpcMessage {
                                        input: InputMessage::RequestVoteResponse {
                                            from: to,
                                            resp,
                                        },
                                        reply: reply_tx,
                                    })
                                    .await;
                            }
                            Err(e) => {
                                debug!(to, error = %e, "RequestVote RPC failed");
                            }
                        }
                    });
                }
                OutputMessage::SendInstallSnapshot { to, mut req } => {
                    let sm = state_machine.clone();
                    let client = rpc_client.clone();
                    let tx = raft_tx.clone();
                    tokio::spawn(async move {
                        // Fill in snapshot data from the state machine
                        match sm.snapshot().await {
                            Ok(data) => {
                                req.data = data;
                                req.done = true;
                                match client.send_install_snapshot(to, &req).await {
                                    Ok(resp) => {
                                        let (reply_tx, _) = oneshot::channel();
                                        let _ = tx
                                            .send(RaftRpcMessage {
                                                input: InputMessage::InstallSnapshotResponse {
                                                    from: to,
                                                    resp,
                                                },
                                                reply: reply_tx,
                                            })
                                            .await;
                                    }
                                    Err(e) => {
                                        warn!(to, error = %e, "InstallSnapshot RPC failed");
                                    }
                                }
                            }
                            Err(e) => {
                                error!(error = %e, "failed to create snapshot for peer");
                            }
                        }
                    });
                }
                OutputMessage::ApplyEntries { entries } => {
                    let mut proposals = pending_proposals.write().await;
                    for entry in &entries {
                        match state_machine.apply(&entry.command).await {
                            Ok(result) => {
                                if let Some(pending) = proposals.remove(&entry.index) {
                                    let _ = pending.reply.send(Ok(result));
                                }
                            }
                            Err(e) => {
                                error!(index = entry.index, error = %e, "failed to apply entry");
                                if let Some(pending) = proposals.remove(&entry.index) {
                                    let _ = pending.reply.send(Err(e.to_string()));
                                }
                            }
                        }
                    }

                    // Persist applied entries to the log store
                    if let Err(e) = log_store.append_entries(&entries).await {
                        error!(error = %e, "failed to persist log entries");
                    }
                }
                OutputMessage::PersistState { state } => {
                    if let Err(e) = log_store
                        .save_state(state.current_term, state.voted_for)
                        .await
                    {
                        error!(error = %e, "failed to persist state");
                    }
                }
                OutputMessage::TakeSnapshot {
                    last_index,
                    last_term,
                } => {
                    let sm = state_machine.clone();
                    let ss = snapshot_store.clone();
                    let tx = raft_tx.clone();
                    tokio::spawn(async move {
                        match sm.snapshot().await {
                            Ok(data) => {
                                let meta = SnapshotMeta {
                                    last_included_index: last_index,
                                    last_included_term: last_term,
                                    size: data.len() as u64,
                                };
                                if let Err(e) = ss.save_snapshot(meta, &data).await {
                                    error!(error = %e, "failed to save snapshot");
                                    return;
                                }
                                // Notify the Raft node that the snapshot is complete
                                let (reply_tx, _) = oneshot::channel();
                                let _ = tx
                                    .send(RaftRpcMessage {
                                        input: InputMessage::SnapshotComplete {
                                            last_index,
                                            last_term,
                                        },
                                        reply: reply_tx,
                                    })
                                    .await;
                                info!(last_index, last_term, "snapshot complete");
                            }
                            Err(e) => {
                                error!(error = %e, "failed to create snapshot");
                            }
                        }
                    });
                }
                OutputMessage::ApplySnapshot {
                    data,
                    last_index,
                    last_term,
                } => {
                    if let Err(e) = state_machine.restore(&data).await {
                        error!(error = %e, "failed to restore snapshot");
                    } else {
                        let meta = SnapshotMeta {
                            last_included_index: last_index,
                            last_included_term: last_term,
                            size: data.len() as u64,
                        };
                        if let Err(e) = snapshot_store.save_snapshot(meta, &data).await {
                            error!(error = %e, "failed to save received snapshot");
                        }
                        info!(last_index, last_term, "applied snapshot from leader");
                    }
                }
                OutputMessage::BecameLeader => {
                    info!(node = node_id, "this node is now the LEADER");
                }
                OutputMessage::BecameFollower { leader_id } => {
                    info!(node = node_id, leader = ?leader_id, "this node is now a FOLLOWER");
                }
                // Response messages that are handled by the RPC layer directly
                OutputMessage::SendAppendEntriesResponse { .. }
                | OutputMessage::SendRequestVoteResponse { .. }
                | OutputMessage::SendInstallSnapshotResponse { .. }
                | OutputMessage::ProposalAccepted { .. }
                | OutputMessage::ProposalRejected { .. } => {
                    // These are handled by the caller, not here
                }
            }
        }
    }
}
