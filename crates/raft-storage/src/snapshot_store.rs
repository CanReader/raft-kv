use std::path::{Path, PathBuf};

use async_trait::async_trait;
use tracing::debug;

use raft_core::SnapshotMeta;

use crate::SnapshotStorage;

/// File-based snapshot storage.
///
/// Each snapshot is stored as `snapshot-{index}-{term}.bin` with a JSON
/// metadata sidecar at `snapshot-{index}-{term}.meta.json`.
pub struct FileSnapshotStorage {
    dir: PathBuf,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SnapshotMetaFile {
    last_included_index: u64,
    last_included_term: u64,
    size: u64,
}

impl FileSnapshotStorage {
    pub fn new(dir: impl AsRef<Path>) -> anyhow::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    fn snapshot_path(&self, index: u64, term: u64) -> PathBuf {
        self.dir
            .join(format!("snapshot-{:020}-{:020}.bin", index, term))
    }

    fn meta_path(&self, index: u64, term: u64) -> PathBuf {
        self.dir
            .join(format!("snapshot-{:020}-{:020}.meta.json", index, term))
    }
}

#[async_trait]
impl SnapshotStorage for FileSnapshotStorage {
    async fn save_snapshot(&self, meta: SnapshotMeta, data: &[u8]) -> anyhow::Result<()> {
        let snap_path = self.snapshot_path(meta.last_included_index, meta.last_included_term);
        let meta_path = self.meta_path(meta.last_included_index, meta.last_included_term);

        let meta_file = SnapshotMetaFile {
            last_included_index: meta.last_included_index,
            last_included_term: meta.last_included_term,
            size: data.len() as u64,
        };

        tokio::fs::write(&snap_path, data).await?;
        tokio::fs::write(&meta_path, serde_json::to_string_pretty(&meta_file)?).await?;

        debug!(
            index = meta.last_included_index,
            term = meta.last_included_term,
            bytes = data.len(),
            "saved snapshot"
        );

        // Clean up old snapshots — keep only the latest
        self.cleanup_old_snapshots(meta.last_included_index, meta.last_included_term)
            .await?;

        Ok(())
    }

    async fn load_latest_snapshot(&self) -> anyhow::Result<Option<(SnapshotMeta, Vec<u8>)>> {
        let mut entries = tokio::fs::read_dir(&self.dir).await?;
        let mut latest: Option<(u64, u64, PathBuf, PathBuf)> = None;

        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.ends_with(".meta.json") {
                let meta_path = entry.path();
                let meta_content = tokio::fs::read_to_string(&meta_path).await?;
                let meta: SnapshotMetaFile = serde_json::from_str(&meta_content)?;

                let snap_path =
                    self.snapshot_path(meta.last_included_index, meta.last_included_term);

                match &latest {
                    Some((idx, _, _, _)) if meta.last_included_index <= *idx => {}
                    _ => {
                        latest = Some((
                            meta.last_included_index,
                            meta.last_included_term,
                            snap_path,
                            meta_path,
                        ));
                    }
                }
            }
        }

        match latest {
            Some((index, term, snap_path, _)) => {
                let data = tokio::fs::read(&snap_path).await?;
                debug!(index, term, bytes = data.len(), "loaded snapshot");
                Ok(Some((
                    SnapshotMeta {
                        last_included_index: index,
                        last_included_term: term,
                        size: data.len() as u64,
                    },
                    data,
                )))
            }
            None => Ok(None),
        }
    }
}

impl FileSnapshotStorage {
    async fn cleanup_old_snapshots(&self, keep_index: u64, keep_term: u64) -> anyhow::Result<()> {
        let mut entries = tokio::fs::read_dir(&self.dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().to_string();
            let keep_snap = format!("snapshot-{:020}-{:020}", keep_index, keep_term);
            if (name.ends_with(".bin") || name.ends_with(".meta.json"))
                && !name.starts_with(&keep_snap)
            {
                tokio::fs::remove_file(entry.path()).await?;
            }
        }
        Ok(())
    }
}
