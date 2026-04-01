use crate::log::LogEntry;
use crate::state::PersistentState;

// ---- Input messages: fed into the RaftNode state machine ----

#[derive(Debug)]
pub enum InputMessage {
    /// Timer tick — drives election timeouts and heartbeat intervals.
    Tick,
    /// A client proposes a command to be replicated.
    Propose {
        id: Vec<u8>,
        command: Vec<u8>,
    },
    /// Received AppendEntries RPC from a peer.
    AppendEntries {
        from: u64,
        req: AppendEntriesReq,
    },
    /// Received AppendEntries response from a peer.
    AppendEntriesResponse {
        from: u64,
        resp: AppendEntriesResp,
    },
    /// Received RequestVote RPC from a peer.
    RequestVote {
        from: u64,
        req: RequestVoteReq,
    },
    /// Received RequestVote response from a peer.
    RequestVoteResponse {
        from: u64,
        resp: RequestVoteResp,
    },
    /// Received InstallSnapshot RPC from a peer.
    InstallSnapshot {
        from: u64,
        req: InstallSnapshotReq,
    },
    /// Received InstallSnapshot response from a peer.
    InstallSnapshotResponse {
        from: u64,
        resp: InstallSnapshotResp,
    },
    /// Notify the Raft node that a snapshot has been taken at the given index.
    SnapshotComplete {
        last_index: u64,
        last_term: u64,
    },
}

// ---- Output messages: produced by the RaftNode state machine ----

#[derive(Debug)]
pub enum OutputMessage {
    SendAppendEntries { to: u64, req: AppendEntriesReq },
    SendAppendEntriesResponse { to: u64, resp: AppendEntriesResp },
    SendRequestVote { to: u64, req: RequestVoteReq },
    SendRequestVoteResponse { to: u64, resp: RequestVoteResp },
    SendInstallSnapshot { to: u64, req: InstallSnapshotReq },
    SendInstallSnapshotResponse { to: u64, resp: InstallSnapshotResp },
    /// Committed entries ready to be applied to the state machine.
    ApplyEntries { entries: Vec<LogEntry> },
    /// Persistent state must be durably saved before any further RPCs.
    PersistState { state: PersistentState },
    /// The state machine should take a snapshot at this point.
    TakeSnapshot { last_index: u64, last_term: u64 },
    /// Notification: this node became the leader.
    BecameLeader,
    /// Notification: this node became a follower.
    BecameFollower { leader_id: Option<u64> },
    /// A proposal was accepted and assigned this log index.
    ProposalAccepted { id: Vec<u8>, index: u64 },
    /// A proposal was rejected (not leader).
    ProposalRejected { id: Vec<u8>, leader_id: Option<u64> },
    /// Apply a received snapshot to the state machine.
    ApplySnapshot { data: Vec<u8>, last_index: u64, last_term: u64 },
}

// ---- Internal request/response types (decoupled from protobuf) ----

#[derive(Debug, Clone)]
pub struct AppendEntriesReq {
    pub term: u64,
    pub leader_id: u64,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone)]
pub struct AppendEntriesResp {
    pub term: u64,
    pub success: bool,
    pub conflict_term: u64,
    pub conflict_index: u64,
}

#[derive(Debug, Clone)]
pub struct RequestVoteReq {
    pub term: u64,
    pub candidate_id: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone)]
pub struct RequestVoteResp {
    pub term: u64,
    pub vote_granted: bool,
}

#[derive(Debug, Clone)]
pub struct InstallSnapshotReq {
    pub term: u64,
    pub leader_id: u64,
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub offset: u64,
    pub data: Vec<u8>,
    pub done: bool,
}

#[derive(Debug, Clone)]
pub struct InstallSnapshotResp {
    pub term: u64,
}
