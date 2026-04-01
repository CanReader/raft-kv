/// Configuration for a Raft node. Timeouts are expressed in ticks (not wall-clock time)
/// so the core algorithm remains deterministic and testable.
#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// This node's unique identifier.
    pub id: u64,
    /// IDs of all peer nodes in the cluster.
    pub peers: Vec<u64>,
    /// Minimum election timeout in ticks.
    pub election_timeout_min: u64,
    /// Maximum election timeout in ticks.
    pub election_timeout_max: u64,
    /// Heartbeat interval in ticks (leader sends AppendEntries at this rate).
    pub heartbeat_interval: u64,
    /// Maximum number of log entries to include in a single AppendEntries RPC.
    pub max_entries_per_append: usize,
    /// Trigger a snapshot after the log grows beyond this many entries past the last snapshot.
    pub snapshot_threshold: u64,
    /// Maximum bytes per InstallSnapshot chunk.
    pub max_snapshot_chunk_size: usize,
}

impl RaftConfig {
    pub fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    pub fn quorum_size(&self) -> usize {
        self.cluster_size() / 2 + 1
    }
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            id: 1,
            peers: vec![],
            election_timeout_min: 15,
            election_timeout_max: 30,
            heartbeat_interval: 5,
            max_entries_per_append: 64,
            snapshot_threshold: 10_000,
            max_snapshot_chunk_size: 1024 * 1024,
        }
    }
}
