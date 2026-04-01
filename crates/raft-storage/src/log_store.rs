use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use rocksdb::{IteratorMode, Options, DB};
use tracing::debug;

use raft_core::LogEntry;

use crate::LogStorage;

const META_TERM_KEY: &[u8] = b"__meta:term";
const META_VOTED_FOR_KEY: &[u8] = b"__meta:voted_for";

/// RocksDB-backed durable storage for the Raft log and persistent state.
///
/// Log entries are stored with big-endian u64 keys for natural ordering.
/// Persistent state (current_term, voted_for) is stored under special meta keys.
pub struct RocksLogStore {
    db: Arc<DB>,
}

impl RocksLogStore {
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = DB::open(&opts, path)?;
        Ok(Self { db: Arc::new(db) })
    }

    fn index_key(index: u64) -> [u8; 8] {
        index.to_be_bytes()
    }
}

#[async_trait]
impl LogStorage for RocksLogStore {
    async fn append_entries(&self, entries: &[LogEntry]) -> anyhow::Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        for entry in entries {
            let key = Self::index_key(entry.index);
            let value = bincode::serialize(entry)?;
            batch.put(key, value);
        }
        self.db.write(batch)?;
        debug!(count = entries.len(), "appended log entries");
        Ok(())
    }

    async fn get_entries(&self, from: u64, to: u64) -> anyhow::Result<Vec<LogEntry>> {
        let mut entries = Vec::new();
        let start_key = Self::index_key(from);
        let iter = self
            .db
            .iterator(IteratorMode::From(&start_key, rocksdb::Direction::Forward));

        for item in iter {
            let (key, value) = item?;
            if key.len() != 8 {
                continue;
            }
            let idx = u64::from_be_bytes(key[..8].try_into().unwrap());
            if idx >= to {
                break;
            }
            let entry: LogEntry = bincode::deserialize(&value)?;
            entries.push(entry);
        }

        Ok(entries)
    }

    async fn truncate_from(&self, index: u64) -> anyhow::Result<()> {
        let start_key = Self::index_key(index);
        let mut batch = rocksdb::WriteBatch::default();
        let iter = self
            .db
            .iterator(IteratorMode::From(&start_key, rocksdb::Direction::Forward));

        for item in iter {
            let (key, _) = item?;
            if key.len() != 8 {
                continue;
            }
            batch.delete(&key);
        }
        self.db.write(batch)?;
        debug!(from = index, "truncated log entries");
        Ok(())
    }

    async fn last_index(&self) -> anyhow::Result<u64> {
        let iter = self.db.iterator(IteratorMode::End);
        for item in iter {
            let (key, _) = item?;
            if key.len() == 8 {
                return Ok(u64::from_be_bytes(key[..8].try_into().unwrap()));
            }
        }
        Ok(0)
    }

    async fn save_state(&self, term: u64, voted_for: Option<u64>) -> anyhow::Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        batch.put(META_TERM_KEY, term.to_be_bytes());
        match voted_for {
            Some(id) => batch.put(META_VOTED_FOR_KEY, id.to_be_bytes()),
            None => batch.delete(META_VOTED_FOR_KEY),
        }
        self.db.write(batch)?;
        Ok(())
    }

    async fn load_state(&self) -> anyhow::Result<(u64, Option<u64>)> {
        let term = match self.db.get(META_TERM_KEY)? {
            Some(bytes) => u64::from_be_bytes(bytes[..8].try_into().unwrap()),
            None => 0,
        };
        let voted_for = match self.db.get(META_VOTED_FOR_KEY)? {
            Some(bytes) => Some(u64::from_be_bytes(bytes[..8].try_into().unwrap())),
            None => None,
        };
        Ok((term, voted_for))
    }
}
