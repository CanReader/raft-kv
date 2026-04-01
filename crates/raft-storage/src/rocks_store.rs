use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use rocksdb::{IteratorMode, Options, DB};
use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::StateMachine;

/// Commands that can be applied to the key-value state machine.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    Put { key: String, value: Vec<u8> },
    Delete { key: String },
    Noop,
}

/// RocksDB-backed key-value state machine.
pub struct RocksStateMachine {
    db: Arc<DB>,
}

impl RocksStateMachine {
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_write_buffer_size(64 * 1024 * 1024);
        opts.set_max_write_buffer_number(3);
        let db = DB::open(&opts, path)?;
        Ok(Self { db: Arc::new(db) })
    }

    pub fn get_value(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
        Ok(self.db.get(key.as_bytes())?)
    }
}

#[async_trait]
impl StateMachine for RocksStateMachine {
    async fn apply(&self, command: &[u8]) -> anyhow::Result<Vec<u8>> {
        if command.is_empty() {
            // No-op entry (leader term marker)
            return Ok(vec![]);
        }

        let cmd: Command = bincode::deserialize(command)?;
        match cmd {
            Command::Put { ref key, ref value } => {
                self.db.put(key.as_bytes(), value)?;
                debug!(key = %key, "applied put");
                Ok(vec![])
            }
            Command::Delete { ref key } => {
                self.db.delete(key.as_bytes())?;
                debug!(key = %key, "applied delete");
                Ok(vec![])
            }
            Command::Noop => Ok(vec![]),
        }
    }

    async fn snapshot(&self) -> anyhow::Result<Vec<u8>> {
        let snapshot = self.db.snapshot();
        let mut data: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let iter = snapshot.iterator(IteratorMode::Start);
        for item in iter {
            let (key, value) = item?;
            data.push((key.to_vec(), value.to_vec()));
        }
        let encoded = bincode::serialize(&data)?;
        debug!(
            entries = data.len(),
            bytes = encoded.len(),
            "created snapshot"
        );
        Ok(encoded)
    }

    async fn restore(&self, snapshot: &[u8]) -> anyhow::Result<()> {
        let data: Vec<(Vec<u8>, Vec<u8>)> = bincode::deserialize(snapshot)?;

        // Clear existing data
        let iter = self.db.iterator(IteratorMode::Start);
        for item in iter {
            let (key, _) = item?;
            self.db.delete(&key)?;
        }

        // Restore from snapshot
        for (key, value) in &data {
            self.db.put(key, value)?;
        }

        debug!(entries = data.len(), "restored from snapshot");
        Ok(())
    }

    async fn get(&self, key: &[u8]) -> anyhow::Result<Option<Vec<u8>>> {
        Ok(self.db.get(key)?)
    }
}
