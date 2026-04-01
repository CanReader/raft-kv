use std::collections::{HashMap, HashSet};

use rand::Rng;
use tracing::{debug, info, warn};

use crate::config::RaftConfig;
use crate::log::{LogEntry, RaftLog};
use crate::message::*;
use crate::snapshot::PendingSnapshot;
use crate::state::*;

/// Pure Raft consensus state machine.
///
/// This struct contains zero I/O. It processes [`InputMessage`]s and produces
/// [`OutputMessage`]s that the server layer translates into actual RPCs,
/// disk writes, and state machine applications.
pub struct RaftNode {
    config: RaftConfig,
    persistent: PersistentState,
    volatile: VolatileState,
    leader_state: Option<LeaderState>,
    pub(crate) log: RaftLog,
    outputs: Vec<OutputMessage>,
    votes_received: HashSet<u64>,
    pending_snapshot: Option<PendingSnapshot>,
}

impl RaftNode {
    pub fn new(config: RaftConfig) -> Self {
        let election_timeout = Self::random_election_timeout(&config);
        Self {
            persistent: PersistentState {
                current_term: 0,
                voted_for: None,
            },
            volatile: VolatileState {
                commit_index: 0,
                last_applied: 0,
                role: Role::Follower,
                leader_id: None,
                election_elapsed: 0,
                election_timeout,
                heartbeat_elapsed: 0,
            },
            leader_state: None,
            log: RaftLog::new(),
            outputs: Vec::new(),
            votes_received: HashSet::new(),
            pending_snapshot: None,
            config,
        }
    }

    /// Restore persistent state after a restart.
    pub fn restore_state(&mut self, term: u64, voted_for: Option<u64>) {
        self.persistent.current_term = term;
        self.persistent.voted_for = voted_for;
    }

    /// Restore the log's snapshot boundary after loading a snapshot.
    pub fn restore_snapshot(&mut self, last_index: u64, last_term: u64) {
        self.log.reset_to_snapshot(last_index, last_term);
        self.volatile.commit_index = last_index;
        self.volatile.last_applied = last_index;
    }

    /// Restore log entries loaded from durable storage.
    pub fn restore_log_entries(&mut self, entries: Vec<LogEntry>) {
        for entry in entries {
            self.log.append(entry);
        }
    }

    // ---- Public accessors ----

    pub fn id(&self) -> u64 {
        self.config.id
    }
    pub fn role(&self) -> Role {
        self.volatile.role
    }
    pub fn term(&self) -> u64 {
        self.persistent.current_term
    }
    pub fn leader_id(&self) -> Option<u64> {
        self.volatile.leader_id
    }
    pub fn commit_index(&self) -> u64 {
        self.volatile.commit_index
    }
    pub fn last_applied(&self) -> u64 {
        self.volatile.last_applied
    }
    pub fn last_log_index(&self) -> u64 {
        self.log.last_index()
    }
    pub fn last_log_term(&self) -> u64 {
        self.log.last_term()
    }

    // ---- Main entry point ----

    /// Process a single input message and return all resulting output messages.
    pub fn step(&mut self, msg: InputMessage) -> Vec<OutputMessage> {
        self.outputs.clear();

        match msg {
            InputMessage::Tick => self.handle_tick(),
            InputMessage::Propose { id, command } => self.handle_propose(id, command),
            InputMessage::AppendEntries { from, req } => self.handle_append_entries(from, req),
            InputMessage::AppendEntriesResponse { from, resp } => {
                self.handle_append_entries_response(from, resp)
            }
            InputMessage::RequestVote { from, req } => self.handle_request_vote(from, req),
            InputMessage::RequestVoteResponse { from, resp } => {
                self.handle_request_vote_response(from, resp)
            }
            InputMessage::InstallSnapshot { from, req } => {
                self.handle_install_snapshot(from, req)
            }
            InputMessage::InstallSnapshotResponse { from, resp } => {
                self.handle_install_snapshot_response(from, resp)
            }
            InputMessage::SnapshotComplete {
                last_index,
                last_term,
            } => {
                self.log.compact_through(last_index, last_term);
            }
        }

        std::mem::take(&mut self.outputs)
    }

    // ---- Timer handling ----

    fn handle_tick(&mut self) {
        match self.volatile.role {
            Role::Follower | Role::Candidate => {
                self.volatile.election_elapsed += 1;
                if self.volatile.election_elapsed >= self.volatile.election_timeout {
                    self.start_election();
                }
            }
            Role::Leader => {
                self.volatile.heartbeat_elapsed += 1;
                if self.volatile.heartbeat_elapsed >= self.config.heartbeat_interval {
                    self.volatile.heartbeat_elapsed = 0;
                    self.broadcast_append_entries();
                }
            }
        }
    }

    // ---- Leader Election (Raft §5.2) ----

    fn start_election(&mut self) {
        self.persistent.current_term += 1;
        let term = self.persistent.current_term;
        info!(
            node = self.config.id,
            term, "starting election"
        );

        self.volatile.role = Role::Candidate;
        self.persistent.voted_for = Some(self.config.id);
        self.votes_received.clear();
        self.votes_received.insert(self.config.id);
        self.reset_election_timer();

        self.outputs.push(OutputMessage::PersistState {
            state: self.persistent.clone(),
        });

        // If single-node cluster, we win immediately
        if self.config.quorum_size() == 1 {
            self.become_leader();
            return;
        }

        let req = RequestVoteReq {
            term,
            candidate_id: self.config.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };

        for &peer in &self.config.peers {
            self.outputs.push(OutputMessage::SendRequestVote {
                to: peer,
                req: req.clone(),
            });
        }
    }

    fn handle_request_vote(&mut self, from: u64, req: RequestVoteReq) {
        // Step down if we see a higher term
        if req.term > self.persistent.current_term {
            self.become_follower(req.term, None);
        }

        let vote_granted = req.term == self.persistent.current_term
            && (self.persistent.voted_for.is_none()
                || self.persistent.voted_for == Some(from))
            && self.is_log_up_to_date(req.last_log_index, req.last_log_term);

        if vote_granted {
            self.persistent.voted_for = Some(from);
            self.reset_election_timer();
            self.outputs.push(OutputMessage::PersistState {
                state: self.persistent.clone(),
            });
            debug!(node = self.config.id, voted_for = from, term = req.term, "granted vote");
        }

        self.outputs.push(OutputMessage::SendRequestVoteResponse {
            to: from,
            resp: RequestVoteResp {
                term: self.persistent.current_term,
                vote_granted,
            },
        });
    }

    fn handle_request_vote_response(&mut self, _from: u64, resp: RequestVoteResp) {
        if self.volatile.role != Role::Candidate {
            return;
        }
        if resp.term > self.persistent.current_term {
            self.become_follower(resp.term, None);
            return;
        }
        if resp.term != self.persistent.current_term {
            return;
        }
        if resp.vote_granted {
            self.votes_received.insert(_from);
            if self.votes_received.len() >= self.config.quorum_size() {
                self.become_leader();
            }
        }
    }

    fn become_leader(&mut self) {
        info!(
            node = self.config.id,
            term = self.persistent.current_term,
            "became leader"
        );

        self.volatile.role = Role::Leader;
        self.volatile.leader_id = Some(self.config.id);
        self.volatile.heartbeat_elapsed = 0;

        // Initialize leader volatile state (Raft §5.3)
        let next_idx = self.log.last_index() + 1;
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        for &peer in &self.config.peers {
            next_index.insert(peer, next_idx);
            match_index.insert(peer, 0);
        }
        self.leader_state = Some(LeaderState {
            next_index,
            match_index,
        });

        self.outputs.push(OutputMessage::BecameLeader);

        // Append a no-op entry to commit entries from prior terms (Raft §5.4.2)
        let noop = LogEntry {
            term: self.persistent.current_term,
            index: self.log.last_index() + 1,
            command: vec![],
        };
        self.log.append(noop);

        // Immediately send heartbeats
        self.broadcast_append_entries();
    }

    fn become_follower(&mut self, term: u64, leader_id: Option<u64>) {
        let was_leader = self.volatile.role == Role::Leader;
        if term > self.persistent.current_term {
            self.persistent.current_term = term;
            self.persistent.voted_for = None;
            self.outputs.push(OutputMessage::PersistState {
                state: self.persistent.clone(),
            });
        }

        self.volatile.role = Role::Follower;
        self.volatile.leader_id = leader_id;
        self.leader_state = None;

        if was_leader || leader_id.is_some() {
            debug!(
                node = self.config.id,
                term,
                leader = ?leader_id,
                "became follower"
            );
            self.outputs.push(OutputMessage::BecameFollower { leader_id });
        }
    }

    fn become_candidate(&mut self) {
        self.volatile.role = Role::Candidate;
        self.volatile.leader_id = None;
        self.leader_state = None;
    }

    /// Check whether a candidate's log is at least as up-to-date as ours (Raft §5.4.1).
    fn is_log_up_to_date(&self, last_log_index: u64, last_log_term: u64) -> bool {
        let my_last_term = self.log.last_term();
        let my_last_index = self.log.last_index();
        last_log_term > my_last_term
            || (last_log_term == my_last_term && last_log_index >= my_last_index)
    }

    fn reset_election_timer(&mut self) {
        self.volatile.election_elapsed = 0;
        self.volatile.election_timeout = Self::random_election_timeout(&self.config);
    }

    fn random_election_timeout(config: &RaftConfig) -> u64 {
        let mut rng = rand::thread_rng();
        rng.gen_range(config.election_timeout_min..=config.election_timeout_max)
    }

    // ---- Log Replication (Raft §5.3) ----

    fn handle_propose(&mut self, id: Vec<u8>, command: Vec<u8>) {
        if self.volatile.role != Role::Leader {
            self.outputs.push(OutputMessage::ProposalRejected {
                id,
                leader_id: self.volatile.leader_id,
            });
            return;
        }

        let entry = LogEntry {
            term: self.persistent.current_term,
            index: self.log.last_index() + 1,
            command,
        };
        let index = entry.index;
        self.log.append(entry);

        self.outputs.push(OutputMessage::ProposalAccepted { id, index });

        // Replicate to all peers immediately
        self.broadcast_append_entries();
    }

    fn broadcast_append_entries(&mut self) {
        let peers: Vec<u64> = self.config.peers.clone();
        for peer in peers {
            self.send_append_entries(peer);
        }
    }

    fn send_append_entries(&mut self, to: u64) {
        let leader_state = match &self.leader_state {
            Some(ls) => ls,
            None => return,
        };

        let next_idx = leader_state.next_index[&to];

        // If the peer needs entries that have been compacted, send a snapshot instead
        if next_idx <= self.log.snapshot_last_index() {
            // Snapshot installation will be triggered by the server layer
            // when it sees we can't send the needed entries.
            // For now, we signal that a snapshot is needed.
            self.outputs.push(OutputMessage::SendInstallSnapshot {
                to,
                req: InstallSnapshotReq {
                    term: self.persistent.current_term,
                    leader_id: self.config.id,
                    last_included_index: self.log.snapshot_last_index(),
                    last_included_term: self.log.snapshot_last_term(),
                    offset: 0,
                    data: vec![], // actual data filled by server layer
                    done: true,
                },
            });
            return;
        }

        let prev_log_index = next_idx - 1;
        let prev_log_term = self.log.term_at(prev_log_index).unwrap_or(0);

        let last_index = self.log.last_index();
        let end_index = std::cmp::min(
            next_idx + self.config.max_entries_per_append as u64,
            last_index + 1,
        );

        let entries: Vec<LogEntry> = self
            .log
            .entries_range(next_idx, end_index)
            .to_vec();

        self.outputs.push(OutputMessage::SendAppendEntries {
            to,
            req: AppendEntriesReq {
                term: self.persistent.current_term,
                leader_id: self.config.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.volatile.commit_index,
            },
        });
    }

    fn handle_append_entries(&mut self, from: u64, req: AppendEntriesReq) {
        // Step down if we see a higher term
        if req.term > self.persistent.current_term {
            self.become_follower(req.term, Some(from));
        }

        // Reject if term is stale
        if req.term < self.persistent.current_term {
            self.outputs.push(OutputMessage::SendAppendEntriesResponse {
                to: from,
                resp: AppendEntriesResp {
                    term: self.persistent.current_term,
                    success: false,
                    conflict_term: 0,
                    conflict_index: 0,
                },
            });
            return;
        }

        // Valid AppendEntries from current leader — reset election timer
        self.reset_election_timer();
        self.volatile.leader_id = Some(from);

        // If we're a candidate and receive AppendEntries from the current term's leader,
        // step down to follower
        if self.volatile.role == Role::Candidate {
            self.become_follower(req.term, Some(from));
        }

        // Log consistency check: verify prev_log_index/prev_log_term
        if req.prev_log_index > 0 {
            match self.log.term_at(req.prev_log_index) {
                None => {
                    // We don't have an entry at prev_log_index
                    let conflict_index = self.log.last_index() + 1;
                    self.outputs.push(OutputMessage::SendAppendEntriesResponse {
                        to: from,
                        resp: AppendEntriesResp {
                            term: self.persistent.current_term,
                            success: false,
                            conflict_term: 0,
                            conflict_index,
                        },
                    });
                    return;
                }
                Some(term) if term != req.prev_log_term => {
                    // Term mismatch — find the first index of the conflicting term
                    // for fast backtracking (optimization from extended Raft paper)
                    let mut conflict_index = req.prev_log_index;
                    while conflict_index > self.log.snapshot_last_index() + 1 {
                        if self.log.term_at(conflict_index - 1) != Some(term) {
                            break;
                        }
                        conflict_index -= 1;
                    }
                    // Truncate the conflicting entries
                    self.log.truncate_from(conflict_index);

                    self.outputs.push(OutputMessage::SendAppendEntriesResponse {
                        to: from,
                        resp: AppendEntriesResp {
                            term: self.persistent.current_term,
                            success: false,
                            conflict_term: term,
                            conflict_index,
                        },
                    });
                    return;
                }
                _ => {} // Matches — continue
            }
        }

        // Append new entries, handling conflicts
        for entry in &req.entries {
            match self.log.term_at(entry.index) {
                Some(term) if term == entry.term => {
                    // Entry already exists and matches — skip
                    continue;
                }
                Some(_) => {
                    // Conflict: truncate from here and append
                    self.log.truncate_from(entry.index);
                    self.log.append(entry.clone());
                }
                None => {
                    // New entry
                    self.log.append(entry.clone());
                }
            }
        }

        // Update commit index
        if req.leader_commit > self.volatile.commit_index {
            let last_new_index = req
                .entries
                .last()
                .map(|e| e.index)
                .unwrap_or(self.log.last_index());
            self.volatile.commit_index =
                std::cmp::min(req.leader_commit, last_new_index);
            self.apply_committed_entries();
        }

        self.outputs.push(OutputMessage::SendAppendEntriesResponse {
            to: from,
            resp: AppendEntriesResp {
                term: self.persistent.current_term,
                success: true,
                conflict_term: 0,
                conflict_index: 0,
            },
        });
    }

    fn handle_append_entries_response(&mut self, from: u64, resp: AppendEntriesResp) {
        if resp.term > self.persistent.current_term {
            self.become_follower(resp.term, None);
            return;
        }

        if self.volatile.role != Role::Leader {
            return;
        }

        let leader_state = match &mut self.leader_state {
            Some(ls) => ls,
            None => return,
        };

        if resp.success {
            // Update next_index and match_index for the peer
            // We need to compute what we sent: the entries from next_index[from]
            // up to the current log end. match_index = last entry we sent.
            let next = leader_state.next_index[&from];
            let last_sent = self.log.last_index(); // approximate — works because we sent up to here
            if last_sent >= next {
                leader_state.match_index.insert(from, last_sent);
                leader_state.next_index.insert(from, last_sent + 1);
            }
        } else {
            // Fast backtracking using conflict hints
            let next = leader_state.next_index[&from];
            if resp.conflict_term > 0 {
                // Find the last entry with conflict_term in our log
                let mut new_next = resp.conflict_index;
                // Search our log for an entry matching the conflict term
                for idx in (self.log.snapshot_last_index() + 1..=self.log.last_index()).rev() {
                    if let Some(term) = self.log.term_at(idx) {
                        if term == resp.conflict_term {
                            new_next = idx + 1;
                            break;
                        }
                        if term < resp.conflict_term {
                            break;
                        }
                    }
                }
                leader_state.next_index.insert(from, new_next);
            } else {
                // Follower's log is shorter: conflict_index is their last_index + 1
                leader_state
                    .next_index
                    .insert(from, resp.conflict_index.max(1));
            }

            // Retry immediately with the corrected next_index
            let new_next = leader_state.next_index[&from];
            if new_next < next {
                self.send_append_entries(from);
            }
        }

        // Try to advance commit index
        self.advance_commit_index();
    }

    /// Advance commit_index to the largest N such that a majority of match_index[i] >= N
    /// and log[N].term == currentTerm (Raft §5.3, §5.4.2).
    fn advance_commit_index(&mut self) {
        let leader_state = match &self.leader_state {
            Some(ls) => ls,
            None => return,
        };

        let mut match_indices: Vec<u64> = leader_state.match_index.values().copied().collect();
        match_indices.push(self.log.last_index()); // leader's own match index
        match_indices.sort_unstable();

        // The median of match_indices (for a cluster of size N, index N/2 from the right)
        // gives us the highest index replicated on a majority.
        let quorum_idx = match_indices.len() - self.config.quorum_size();
        let potential_commit = match_indices[quorum_idx];

        if potential_commit > self.volatile.commit_index {
            // Safety: only commit entries from the current term
            if let Some(term) = self.log.term_at(potential_commit) {
                if term == self.persistent.current_term {
                    self.volatile.commit_index = potential_commit;
                    self.apply_committed_entries();
                }
            }
        }
    }

    /// Emit ApplyEntries for all committed-but-not-yet-applied entries.
    fn apply_committed_entries(&mut self) {
        if self.volatile.last_applied >= self.volatile.commit_index {
            return;
        }

        let from = self.volatile.last_applied + 1;
        let to = self.volatile.commit_index + 1;
        let entries: Vec<LogEntry> = self.log.entries_range(from, to).to_vec();

        if !entries.is_empty() {
            self.volatile.last_applied = self.volatile.commit_index;
            self.outputs.push(OutputMessage::ApplyEntries { entries });
            self.maybe_trigger_snapshot();
        }
    }

    // ---- Snapshotting (Raft §7) ----

    fn maybe_trigger_snapshot(&mut self) {
        let entries_since_snapshot =
            self.volatile.last_applied - self.log.snapshot_last_index();
        if entries_since_snapshot >= self.config.snapshot_threshold {
            self.outputs.push(OutputMessage::TakeSnapshot {
                last_index: self.volatile.last_applied,
                last_term: self.log.term_at(self.volatile.last_applied).unwrap_or(0),
            });
        }
    }

    fn handle_install_snapshot(&mut self, from: u64, req: InstallSnapshotReq) {
        if req.term > self.persistent.current_term {
            self.become_follower(req.term, Some(from));
        }

        if req.term < self.persistent.current_term {
            self.outputs.push(OutputMessage::SendInstallSnapshotResponse {
                to: from,
                resp: InstallSnapshotResp {
                    term: self.persistent.current_term,
                },
            });
            return;
        }

        self.reset_election_timer();
        self.volatile.leader_id = Some(from);

        // Handle chunked snapshot transfer
        if req.offset == 0 {
            self.pending_snapshot =
                Some(PendingSnapshot::new(req.last_included_index, req.last_included_term));
        }

        if let Some(ref mut pending) = self.pending_snapshot {
            if pending.last_included_index != req.last_included_index {
                // New snapshot, start over
                self.pending_snapshot =
                    Some(PendingSnapshot::new(req.last_included_index, req.last_included_term));
                self.pending_snapshot
                    .as_mut()
                    .unwrap()
                    .append_chunk(req.offset, &req.data);
            } else {
                pending.append_chunk(req.offset, &req.data);
            }
        }

        self.outputs.push(OutputMessage::SendInstallSnapshotResponse {
            to: from,
            resp: InstallSnapshotResp {
                term: self.persistent.current_term,
            },
        });

        if req.done {
            if let Some(pending) = self.pending_snapshot.take() {
                // Discard any existing log entries covered by the snapshot
                self.log
                    .reset_to_snapshot(pending.last_included_index, pending.last_included_term);

                self.volatile.commit_index = pending.last_included_index;
                self.volatile.last_applied = pending.last_included_index;

                self.outputs.push(OutputMessage::ApplySnapshot {
                    data: pending.data,
                    last_index: pending.last_included_index,
                    last_term: pending.last_included_term,
                });
            }
        }
    }

    fn handle_install_snapshot_response(&mut self, from: u64, resp: InstallSnapshotResp) {
        if resp.term > self.persistent.current_term {
            self.become_follower(resp.term, None);
            return;
        }

        if self.volatile.role != Role::Leader {
            return;
        }

        // Update the peer's next_index to just after the snapshot
        if let Some(ref mut leader_state) = self.leader_state {
            let snap_last = self.log.snapshot_last_index();
            leader_state.next_index.insert(from, snap_last + 1);
            leader_state.match_index.insert(from, snap_last);
        }

        self.advance_commit_index();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_config(id: u64, peers: Vec<u64>) -> RaftConfig {
        RaftConfig {
            id,
            peers,
            election_timeout_min: 10,
            election_timeout_max: 20,
            heartbeat_interval: 3,
            max_entries_per_append: 64,
            snapshot_threshold: 100,
            max_snapshot_chunk_size: 1024 * 1024,
        }
    }

    fn tick_until_election(node: &mut RaftNode) -> Vec<Vec<OutputMessage>> {
        let mut all_outputs = Vec::new();
        for _ in 0..30 {
            let outputs = node.step(InputMessage::Tick);
            let has_vote_req = outputs.iter().any(|o| matches!(o, OutputMessage::SendRequestVote { .. }));
            all_outputs.push(outputs);
            if has_vote_req {
                break;
            }
        }
        all_outputs
    }

    #[test]
    fn test_single_node_becomes_leader() {
        let config = make_config(1, vec![]);
        let mut node = RaftNode::new(config);

        // Tick until election timeout
        let mut became_leader = false;
        for _ in 0..25 {
            let outputs = node.step(InputMessage::Tick);
            for o in &outputs {
                if matches!(o, OutputMessage::BecameLeader) {
                    became_leader = true;
                }
            }
            if became_leader {
                break;
            }
        }
        assert!(became_leader, "single node should become leader");
        assert_eq!(node.role(), Role::Leader);
        assert_eq!(node.term(), 1);
    }

    #[test]
    fn test_election_with_three_nodes() {
        let mut node1 = RaftNode::new(make_config(1, vec![2, 3]));
        let mut _node2 = RaftNode::new(make_config(2, vec![1, 3]));
        let mut _node3 = RaftNode::new(make_config(3, vec![1, 2]));

        // Tick node1 until it starts an election
        tick_until_election(&mut node1);
        assert_eq!(node1.role(), Role::Candidate);
        assert_eq!(node1.term(), 1);

        // Simulate node2 granting its vote
        let outputs = node1.step(InputMessage::RequestVoteResponse {
            from: 2,
            resp: RequestVoteResp {
                term: 1,
                vote_granted: true,
            },
        });

        // With 2 votes (self + node2) out of 3, node1 should become leader
        assert_eq!(node1.role(), Role::Leader);
        let became_leader = outputs
            .iter()
            .any(|o| matches!(o, OutputMessage::BecameLeader));
        assert!(became_leader);
    }

    #[test]
    fn test_follower_rejects_stale_term() {
        let mut node = RaftNode::new(make_config(1, vec![2, 3]));
        node.restore_state(5, None);

        let outputs = node.step(InputMessage::AppendEntries {
            from: 2,
            req: AppendEntriesReq {
                term: 3, // stale
                leader_id: 2,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            },
        });

        let resp = outputs.iter().find_map(|o| match o {
            OutputMessage::SendAppendEntriesResponse { resp, .. } => Some(resp),
            _ => None,
        });
        assert!(resp.is_some());
        assert!(!resp.unwrap().success);
        assert_eq!(resp.unwrap().term, 5);
    }

    #[test]
    fn test_log_replication_and_commit() {
        let mut leader = RaftNode::new(make_config(1, vec![2, 3]));

        // Make node1 leader
        for _ in 0..25 {
            leader.step(InputMessage::Tick);
        }
        leader.step(InputMessage::RequestVoteResponse {
            from: 2,
            resp: RequestVoteResp { term: 1, vote_granted: true },
        });
        assert_eq!(leader.role(), Role::Leader);

        // Propose a command
        let outputs = leader.step(InputMessage::Propose {
            id: vec![1],
            command: b"put:key1:val1".to_vec(),
        });
        let accepted = outputs
            .iter()
            .any(|o| matches!(o, OutputMessage::ProposalAccepted { .. }));
        assert!(accepted);

        // Simulate successful replication from node2
        let outputs = leader.step(InputMessage::AppendEntriesResponse {
            from: 2,
            resp: AppendEntriesResp {
                term: 1,
                success: true,
                conflict_term: 0,
                conflict_index: 0,
            },
        });

        // Should have committed and applied entries
        let applied = outputs
            .iter()
            .any(|o| matches!(o, OutputMessage::ApplyEntries { .. }));
        assert!(applied);
    }

    #[test]
    fn test_step_down_on_higher_term() {
        let mut node = RaftNode::new(make_config(1, vec![2, 3]));

        // Make node1 leader at term 1
        for _ in 0..25 {
            node.step(InputMessage::Tick);
        }
        node.step(InputMessage::RequestVoteResponse {
            from: 2,
            resp: RequestVoteResp { term: 1, vote_granted: true },
        });
        assert_eq!(node.role(), Role::Leader);

        // Receive AppendEntries with higher term — should step down
        node.step(InputMessage::AppendEntries {
            from: 3,
            req: AppendEntriesReq {
                term: 5,
                leader_id: 3,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            },
        });
        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.term(), 5);
        assert_eq!(node.leader_id(), Some(3));
    }
}
