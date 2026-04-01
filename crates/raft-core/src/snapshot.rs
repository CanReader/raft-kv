/// Metadata about a snapshot.
#[derive(Debug, Clone)]
pub struct SnapshotMeta {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub size: u64,
}

/// State for receiving a chunked snapshot from the leader.
#[derive(Debug)]
pub struct PendingSnapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub data: Vec<u8>,
    pub expected_offset: u64,
}

impl PendingSnapshot {
    pub fn new(last_included_index: u64, last_included_term: u64) -> Self {
        Self {
            last_included_index,
            last_included_term,
            data: Vec::new(),
            expected_offset: 0,
        }
    }

    /// Append a chunk of snapshot data. Returns true if the offset matches expectations.
    pub fn append_chunk(&mut self, offset: u64, data: &[u8]) -> bool {
        if offset != self.expected_offset {
            return false;
        }
        self.data.extend_from_slice(data);
        self.expected_offset += data.len() as u64;
        true
    }
}
