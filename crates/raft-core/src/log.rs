use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub command: Vec<u8>,
}

/// In-memory Raft log with snapshot compaction support.
///
/// After compaction, the log only contains entries after the snapshot boundary.
/// Logical indices are translated to physical offsets via `snapshot_last_index`.
#[derive(Debug)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
    snapshot_last_index: u64,
    snapshot_last_term: u64,
}

impl RaftLog {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            snapshot_last_index: 0,
            snapshot_last_term: 0,
        }
    }

    pub fn snapshot_last_index(&self) -> u64 {
        self.snapshot_last_index
    }

    pub fn snapshot_last_term(&self) -> u64 {
        self.snapshot_last_term
    }

    /// Append a single entry. The caller must set `entry.index` correctly.
    pub fn append(&mut self, entry: LogEntry) {
        debug_assert!(
            entry.index == self.last_index() + 1,
            "append index {} != expected {}",
            entry.index,
            self.last_index() + 1
        );
        self.entries.push(entry);
    }

    /// Get the entry at the given logical index.
    pub fn get(&self, index: u64) -> Option<&LogEntry> {
        self.offset(index).map(|off| &self.entries[off])
    }

    /// Get the term of the entry at the given logical index.
    /// Returns the snapshot term if `index == snapshot_last_index`.
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_last_index {
            return Some(self.snapshot_last_term);
        }
        self.get(index).map(|e| e.term)
    }

    /// Index of the last log entry (or snapshot_last_index if log is empty).
    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.snapshot_last_index)
    }

    /// Term of the last log entry (or snapshot_last_term if log is empty).
    pub fn last_term(&self) -> u64 {
        self.entries
            .last()
            .map(|e| e.term)
            .unwrap_or(self.snapshot_last_term)
    }

    /// Get a slice of entries starting from `start` index (inclusive).
    /// Returns an empty slice if `start` is beyond the last entry.
    pub fn entries_from(&self, start: u64) -> &[LogEntry] {
        match self.offset(start) {
            Some(off) => &self.entries[off..],
            None => &[],
        }
    }

    /// Get entries in the range [from, to) (logical indices).
    pub fn entries_range(&self, from: u64, to: u64) -> &[LogEntry] {
        if from >= to {
            return &[];
        }
        let start = match self.offset(from) {
            Some(off) => off,
            None => return &[],
        };
        let end = match self.offset(to) {
            Some(off) => off,
            None => self.entries.len(),
        };
        &self.entries[start..end]
    }

    /// Delete all entries from `index` onward (inclusive).
    pub fn truncate_from(&mut self, index: u64) {
        if let Some(off) = self.offset(index) {
            self.entries.truncate(off);
        }
    }

    /// Compact the log through `through_index`: discard all entries up to and
    /// including that index. Used after a snapshot is taken.
    pub fn compact_through(&mut self, through_index: u64, through_term: u64) {
        if through_index <= self.snapshot_last_index {
            return;
        }
        if let Some(off) = self.offset(through_index) {
            // Remove entries [0..=off]
            self.entries.drain(..=off);
        } else {
            // The index is beyond our log or exactly at the boundary — clear everything
            self.entries.clear();
        }
        self.snapshot_last_index = through_index;
        self.snapshot_last_term = through_term;
    }

    /// Reset the log after receiving a snapshot that supersedes all local entries.
    pub fn reset_to_snapshot(&mut self, last_index: u64, last_term: u64) {
        self.entries.clear();
        self.snapshot_last_index = last_index;
        self.snapshot_last_term = last_term;
    }

    /// Number of entries currently held in memory.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Convert a logical index to a physical offset in the entries vector.
    fn offset(&self, index: u64) -> Option<usize> {
        if index <= self.snapshot_last_index || index == 0 {
            return None;
        }
        let off = (index - self.snapshot_last_index - 1) as usize;
        if off < self.entries.len() {
            Some(off)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_entry(term: u64, index: u64) -> LogEntry {
        LogEntry {
            term,
            index,
            command: vec![],
        }
    }

    #[test]
    fn test_append_and_get() {
        let mut log = RaftLog::new();
        log.append(make_entry(1, 1));
        log.append(make_entry(1, 2));
        log.append(make_entry(2, 3));

        assert_eq!(log.last_index(), 3);
        assert_eq!(log.last_term(), 2);
        assert_eq!(log.get(1).unwrap().term, 1);
        assert_eq!(log.get(3).unwrap().term, 2);
        assert!(log.get(4).is_none());
    }

    #[test]
    fn test_term_at() {
        let mut log = RaftLog::new();
        assert_eq!(log.term_at(0), Some(0));
        log.append(make_entry(1, 1));
        log.append(make_entry(2, 2));
        assert_eq!(log.term_at(1), Some(1));
        assert_eq!(log.term_at(2), Some(2));
        assert_eq!(log.term_at(3), None);
    }

    #[test]
    fn test_truncate() {
        let mut log = RaftLog::new();
        log.append(make_entry(1, 1));
        log.append(make_entry(1, 2));
        log.append(make_entry(2, 3));

        log.truncate_from(2);
        assert_eq!(log.last_index(), 1);
        assert_eq!(log.len(), 1);
    }

    #[test]
    fn test_compact() {
        let mut log = RaftLog::new();
        for i in 1..=5 {
            log.append(make_entry(1, i));
        }

        log.compact_through(3, 1);
        assert_eq!(log.snapshot_last_index(), 3);
        assert_eq!(log.snapshot_last_term(), 1);
        assert_eq!(log.len(), 2);
        assert!(log.get(3).is_none()); // compacted
        assert_eq!(log.get(4).unwrap().index, 4);
        assert_eq!(log.get(5).unwrap().index, 5);
        assert_eq!(log.last_index(), 5);
    }

    #[test]
    fn test_entries_from() {
        let mut log = RaftLog::new();
        for i in 1..=5 {
            log.append(make_entry(1, i));
        }
        let entries = log.entries_from(3);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].index, 3);
    }

    #[test]
    fn test_reset_to_snapshot() {
        let mut log = RaftLog::new();
        for i in 1..=5 {
            log.append(make_entry(1, i));
        }
        log.reset_to_snapshot(10, 3);
        assert_eq!(log.last_index(), 10);
        assert_eq!(log.last_term(), 3);
        assert!(log.is_empty());
    }

    #[test]
    fn test_compact_then_append() {
        let mut log = RaftLog::new();
        for i in 1..=5 {
            log.append(make_entry(1, i));
        }
        log.compact_through(5, 1);
        assert!(log.is_empty());
        assert_eq!(log.last_index(), 5);

        log.append(make_entry(2, 6));
        assert_eq!(log.last_index(), 6);
        assert_eq!(log.get(6).unwrap().term, 2);
    }
}
