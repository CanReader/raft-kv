use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Role::Follower => write!(f, "Follower"),
            Role::Candidate => write!(f, "Candidate"),
            Role::Leader => write!(f, "Leader"),
        }
    }
}

/// Persistent state — must be durably saved before responding to any RPC.
#[derive(Debug, Clone)]
pub struct PersistentState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
}

/// Volatile state maintained on all servers.
#[derive(Debug)]
pub struct VolatileState {
    pub commit_index: u64,
    pub last_applied: u64,
    pub role: Role,
    pub leader_id: Option<u64>,
    /// Ticks elapsed since last heartbeat received or vote granted.
    pub election_elapsed: u64,
    /// Randomized election timeout for this term (in ticks).
    pub election_timeout: u64,
    /// Ticks elapsed since last heartbeat sent (leader only).
    pub heartbeat_elapsed: u64,
}

/// Volatile state maintained only on the leader, reinitialized after each election.
#[derive(Debug, Clone)]
pub struct LeaderState {
    /// For each peer: index of the next log entry to send.
    pub next_index: HashMap<u64, u64>,
    /// For each peer: index of the highest log entry known to be replicated.
    pub match_index: HashMap<u64, u64>,
}
