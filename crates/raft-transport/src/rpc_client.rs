use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::RwLock;
use tonic::transport::Channel;
use tracing::{debug, warn};

use crate::convert;
use crate::proto;
use crate::proto::raft_service_client::RaftServiceClient;
use raft_core::message::*;

/// gRPC client for sending Raft RPCs to peer nodes.
///
/// Maintains a connection pool with lazy initialization and automatic reconnection.
pub struct RpcClient {
    connections: Arc<RwLock<HashMap<u64, RaftServiceClient<Channel>>>>,
    addresses: HashMap<u64, String>,
}

impl RpcClient {
    pub fn new(peer_addresses: HashMap<u64, String>) -> Self {
        Self {
            connections: Arc::new(RwLock::new(HashMap::new())),
            addresses: peer_addresses,
        }
    }

    async fn get_client(&self, peer_id: u64) -> anyhow::Result<RaftServiceClient<Channel>> {
        // Check cache first
        {
            let conns = self.connections.read().await;
            if let Some(client) = conns.get(&peer_id) {
                return Ok(client.clone());
            }
        }

        // Create new connection
        let addr = self
            .addresses
            .get(&peer_id)
            .ok_or_else(|| anyhow::anyhow!("unknown peer {}", peer_id))?;

        let endpoint = Channel::from_shared(addr.clone())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(5));

        let channel = endpoint.connect().await?;
        let client = RaftServiceClient::new(channel);

        self.connections
            .write()
            .await
            .insert(peer_id, client.clone());

        debug!(peer = peer_id, addr = %addr, "connected to peer");
        Ok(client)
    }

    /// Remove a cached connection (forces reconnect on next use).
    async fn invalidate(&self, peer_id: u64) {
        self.connections.write().await.remove(&peer_id);
    }

    pub async fn send_append_entries(
        &self,
        to: u64,
        req: &AppendEntriesReq,
    ) -> anyhow::Result<AppendEntriesResp> {
        let proto_req = convert::append_entries_req_to_proto(req);
        let mut client = match self.get_client(to).await {
            Ok(c) => c,
            Err(e) => {
                self.invalidate(to).await;
                return Err(e);
            }
        };

        match client
            .append_entries(tonic::Request::new(proto_req))
            .await
        {
            Ok(resp) => Ok(convert::append_entries_resp_from_proto(&resp.into_inner())),
            Err(e) => {
                self.invalidate(to).await;
                Err(anyhow::anyhow!("AppendEntries RPC to {} failed: {}", to, e))
            }
        }
    }

    pub async fn send_request_vote(
        &self,
        to: u64,
        req: &RequestVoteReq,
    ) -> anyhow::Result<RequestVoteResp> {
        let proto_req = convert::request_vote_req_to_proto(req);
        let mut client = match self.get_client(to).await {
            Ok(c) => c,
            Err(e) => {
                self.invalidate(to).await;
                return Err(e);
            }
        };

        match client
            .request_vote(tonic::Request::new(proto_req))
            .await
        {
            Ok(resp) => Ok(convert::request_vote_resp_from_proto(&resp.into_inner())),
            Err(e) => {
                self.invalidate(to).await;
                Err(anyhow::anyhow!("RequestVote RPC to {} failed: {}", to, e))
            }
        }
    }

    pub async fn send_install_snapshot(
        &self,
        to: u64,
        req: &InstallSnapshotReq,
    ) -> anyhow::Result<InstallSnapshotResp> {
        let proto_req = convert::install_snapshot_req_to_proto(req);
        let mut client = match self.get_client(to).await {
            Ok(c) => c,
            Err(e) => {
                self.invalidate(to).await;
                return Err(e);
            }
        };

        match client
            .install_snapshot(tonic::Request::new(proto_req))
            .await
        {
            Ok(resp) => Ok(convert::install_snapshot_resp_from_proto(&resp.into_inner())),
            Err(e) => {
                self.invalidate(to).await;
                Err(anyhow::anyhow!(
                    "InstallSnapshot RPC to {} failed: {}",
                    to,
                    e
                ))
            }
        }
    }
}
