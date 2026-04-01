pub mod log_store;
pub mod rocks_store;
pub mod snapshot_store;

pub use log_store::RocksLogStore;
pub use rocks_store::{Command, RocksStateMachine};
pub use snapshot_store::FileSnapshotStorage;

use async_trait::async_trait;
use raft_core::{LogEntry, SnapshotMeta};

/// Trait for the KV state machine that applies Raft-committed commands.
#[async_trait]
pub trait StateMachine: Send + Sync {
    async fn apply(&self, command: &[u8]) -> anyhow::Result<Vec<u8>>;
    async fn snapshot(&self) -> anyhow::Result<Vec<u8>>;
    async fn restore(&self, snapshot: &[u8]) -> anyhow::Result<()>;
    async fn get(&self, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>>;
}

/// Trait for durable Raft log persistence.
#[async_trait]
pub trait LogStorage: Send + Sync {
    async fn append_entries(&self, entries: &[LogEntry]) -> anyhow::Result<()>;
    async fn get_entries(&self, from: u64, to: u64) -> anyhow::Result<Vec<LogEntry>>;
    async fn truncate_from(&self, index: u64) -> anyhow::Result<()>;
    async fn last_index(&self) -> anyhow::Result<u64>;
    async fn save_state(&self, term: u64, voted_for: Option<u64>) -> anyhow::Result<()>;
    async fn load_state(&self) -> anyhow::Result<(u64, Option<u64>)>;
}

/// Trait for snapshot persistence.
#[async_trait]
pub trait SnapshotStorage: Send + Sync {
    async fn save_snapshot(&self, meta: SnapshotMeta, data: &[u8]) -> anyhow::Result<()>;
    async fn load_latest_snapshot(&self) -> anyhow::Result<Option<(SnapshotMeta, Vec<u8>)>>;
}
