use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};
use tracing::debug;

use raft_core::message::*;

use crate::convert;
use crate::proto;
use crate::proto::raft_service_server::RaftService;

/// Incoming message for the Raft node event loop with a response channel.
pub struct RaftRpcMessage {
    pub input: InputMessage,
    pub reply: oneshot::Sender<Vec<OutputMessage>>,
}

/// gRPC server implementation for inter-node Raft RPCs.
pub struct RaftServiceImpl {
    sender: Arc<mpsc::Sender<RaftRpcMessage>>,
}

impl RaftServiceImpl {
    pub fn new(sender: mpsc::Sender<RaftRpcMessage>) -> Self {
        Self {
            sender: Arc::new(sender),
        }
    }
}

#[tonic::async_trait]
impl RaftService for RaftServiceImpl {
    async fn append_entries(
        &self,
        request: Request<proto::AppendEntriesRequest>,
    ) -> Result<Response<proto::AppendEntriesResponse>, Status> {
        let req = request.into_inner();
        let from = req.leader_id;
        let internal_req = convert::append_entries_req_from_proto(&req);

        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RaftRpcMessage {
                input: InputMessage::AppendEntries {
                    from,
                    req: internal_req,
                },
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("node shutting down"))?;

        let outputs = reply_rx
            .await
            .map_err(|_| Status::internal("node dropped response"))?;

        // Find the AppendEntries response in outputs
        for output in outputs {
            if let OutputMessage::SendAppendEntriesResponse { resp, .. } = output {
                return Ok(Response::new(convert::append_entries_resp_to_proto(&resp)));
            }
        }

        Err(Status::internal("no response generated"))
    }

    async fn request_vote(
        &self,
        request: Request<proto::RequestVoteRequest>,
    ) -> Result<Response<proto::RequestVoteResponse>, Status> {
        let req = request.into_inner();
        let from = req.candidate_id;
        let internal_req = convert::request_vote_req_from_proto(&req);

        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RaftRpcMessage {
                input: InputMessage::RequestVote {
                    from,
                    req: internal_req,
                },
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("node shutting down"))?;

        let outputs = reply_rx
            .await
            .map_err(|_| Status::internal("node dropped response"))?;

        for output in outputs {
            if let OutputMessage::SendRequestVoteResponse { resp, .. } = output {
                return Ok(Response::new(convert::request_vote_resp_to_proto(&resp)));
            }
        }

        Err(Status::internal("no response generated"))
    }

    async fn install_snapshot(
        &self,
        request: Request<proto::InstallSnapshotRequest>,
    ) -> Result<Response<proto::InstallSnapshotResponse>, Status> {
        let req = request.into_inner();
        let from = req.leader_id;
        let internal_req = convert::install_snapshot_req_from_proto(&req);

        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(RaftRpcMessage {
                input: InputMessage::InstallSnapshot {
                    from,
                    req: internal_req,
                },
                reply: reply_tx,
            })
            .await
            .map_err(|_| Status::internal("node shutting down"))?;

        let outputs = reply_rx
            .await
            .map_err(|_| Status::internal("node dropped response"))?;

        for output in outputs {
            if let OutputMessage::SendInstallSnapshotResponse { resp, .. } = output {
                return Ok(Response::new(convert::install_snapshot_resp_to_proto(&resp)));
            }
        }

        Err(Status::internal("no response generated"))
    }
}
