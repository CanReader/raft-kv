use thiserror::Error;

#[derive(Debug, Error)]
pub enum RaftError {
    #[error("not leader, leader is node {leader_id:?}")]
    NotLeader { leader_id: Option<u64> },

    #[error("proposal rejected: {reason}")]
    ProposalRejected { reason: String },

    #[error("log compacted through index {compacted_index}")]
    LogCompacted { compacted_index: u64 },

    #[error("internal error: {0}")]
    Internal(String),
}
