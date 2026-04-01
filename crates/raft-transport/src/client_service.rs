use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot, RwLock};
use tonic::{Request, Response, Status};
use tracing::debug;

use raft_core::message::*;
use raft_storage::{Command, StateMachine};

use crate::proto;
use crate::proto::client_service_server::ClientService;
use crate::raft_service::RaftRpcMessage;

/// A pending client proposal awaiting commit.
pub struct PendingProposal {
    pub reply: oneshot::Sender<Result<Vec<u8>, String>>,
}

/// gRPC server implementation for the client-facing KV API.
pub struct ClientServiceImpl {
    raft_sender: Arc<mpsc::Sender<RaftRpcMessage>>,
    state_machine: Arc<dyn StateMachine>,
    /// Map from proposal ID (log index) to the waiting client.
    pub pending_proposals: Arc<RwLock<HashMap<u64, PendingProposal>>>,
    /// Channel to submit proposals and get the assigned index back.
    proposal_sender: mpsc::Sender<ProposalRequest>,
}

pub struct ProposalRequest {
    pub command: Vec<u8>,
    pub reply: oneshot::Sender<ProposalResult>,
}

pub enum ProposalResult {
    Accepted {
        index: u64,
    },
    Rejected {
        leader_id: Option<u64>,
    },
}

impl ClientServiceImpl {
    pub fn new(
        raft_sender: mpsc::Sender<RaftRpcMessage>,
        state_machine: Arc<dyn StateMachine>,
        proposal_sender: mpsc::Sender<ProposalRequest>,
        pending_proposals: Arc<RwLock<HashMap<u64, PendingProposal>>>,
    ) -> Self {
        Self {
            raft_sender: Arc::new(raft_sender),
            state_machine,
            pending_proposals,
            proposal_sender,
        }
    }

    async fn propose_and_wait(&self, command: Vec<u8>) -> Result<Vec<u8>, Status> {
        let (proposal_reply_tx, proposal_reply_rx) = oneshot::channel();

        self.proposal_sender
            .send(ProposalRequest {
                command,
                reply: proposal_reply_tx,
            })
            .await
            .map_err(|_| Status::internal("node shutting down"))?;

        let result = proposal_reply_rx
            .await
            .map_err(|_| Status::internal("proposal channel dropped"))?;

        match result {
            ProposalResult::Accepted { index } => {
                // Wait for the entry to be committed and applied
                let (commit_tx, commit_rx) = oneshot::channel();
                self.pending_proposals.write().await.insert(
                    index,
                    PendingProposal { reply: commit_tx },
                );

                match tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    commit_rx,
                )
                .await
                {
                    Ok(Ok(Ok(result))) => Ok(result),
                    Ok(Ok(Err(e))) => Err(Status::internal(e)),
                    Ok(Err(_)) => Err(Status::internal("commit notification dropped")),
                    Err(_) => {
                        // Timeout — clean up
                        self.pending_proposals.write().await.remove(&index);
                        Err(Status::deadline_exceeded("proposal timed out"))
                    }
                }
            }
            ProposalResult::Rejected { leader_id } => {
                let hint = leader_id
                    .map(|id| id.to_string())
                    .unwrap_or_default();
                Err(Status::failed_precondition(format!(
                    "not leader; leader_hint={}",
                    hint
                )))
            }
        }
    }
}

#[tonic::async_trait]
impl ClientService for ClientServiceImpl {
    async fn get(
        &self,
        request: Request<proto::GetRequest>,
    ) -> Result<Response<proto::GetResponse>, Status> {
        let req = request.into_inner();

        // For reads, we check if we're the leader by sending a quick probe
        // In a production system, this would use the ReadIndex protocol.
        // For now, we read directly from the state machine.
        match self.state_machine.get(req.key.as_bytes()).await {
            Ok(Some(value)) => Ok(Response::new(proto::GetResponse {
                found: true,
                value,
                leader_hint: String::new(),
            })),
            Ok(None) => Ok(Response::new(proto::GetResponse {
                found: false,
                value: vec![],
                leader_hint: String::new(),
            })),
            Err(e) => Err(Status::internal(e.to_string())),
        }
    }

    async fn put(
        &self,
        request: Request<proto::PutRequest>,
    ) -> Result<Response<proto::PutResponse>, Status> {
        let req = request.into_inner();
        let command = bincode::serialize(&Command::Put {
            key: req.key.clone(),
            value: req.value.clone(),
        })
        .map_err(|e| Status::internal(e.to_string()))?;

        self.propose_and_wait(command).await?;

        Ok(Response::new(proto::PutResponse {
            success: true,
            leader_hint: String::new(),
        }))
    }

    async fn delete(
        &self,
        request: Request<proto::DeleteRequest>,
    ) -> Result<Response<proto::DeleteResponse>, Status> {
        let req = request.into_inner();
        let command = bincode::serialize(&Command::Delete {
            key: req.key.clone(),
        })
        .map_err(|e| Status::internal(e.to_string()))?;

        self.propose_and_wait(command).await?;

        Ok(Response::new(proto::DeleteResponse {
            success: true,
            leader_hint: String::new(),
        }))
    }

    async fn cluster_status(
        &self,
        _request: Request<proto::ClusterStatusRequest>,
    ) -> Result<Response<proto::ClusterStatusResponse>, Status> {
        // Send a status query to the Raft node
        let (reply_tx, reply_rx) = oneshot::channel();
        self.raft_sender
            .send(RaftRpcMessage {
                input: InputMessage::Tick, // Just a ping to get current state
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("node shutting down"))?;

        // We'll get the status from the node metadata instead
        // For now, return a basic response
        let _ = reply_rx.await;

        Ok(Response::new(proto::ClusterStatusResponse {
            leader_id: 0,
            current_term: 0,
            nodes: vec![],
            commit_index: 0,
        }))
    }
}
