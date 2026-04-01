//! Conversions between protobuf types and internal Raft message types.

use raft_core::log::LogEntry;
use raft_core::message::*;

use crate::proto;

// ---- LogEntry conversions ----

pub fn log_entry_to_proto(entry: &LogEntry) -> proto::LogEntry {
    proto::LogEntry {
        term: entry.term,
        index: entry.index,
        command: entry.command.clone(),
    }
}

pub fn log_entry_from_proto(entry: &proto::LogEntry) -> LogEntry {
    LogEntry {
        term: entry.term,
        index: entry.index,
        command: entry.command.clone(),
    }
}

// ---- AppendEntries conversions ----

pub fn append_entries_req_to_proto(req: &AppendEntriesReq) -> proto::AppendEntriesRequest {
    proto::AppendEntriesRequest {
        term: req.term,
        leader_id: req.leader_id,
        prev_log_index: req.prev_log_index,
        prev_log_term: req.prev_log_term,
        entries: req.entries.iter().map(log_entry_to_proto).collect(),
        leader_commit: req.leader_commit,
    }
}

pub fn append_entries_req_from_proto(req: &proto::AppendEntriesRequest) -> AppendEntriesReq {
    AppendEntriesReq {
        term: req.term,
        leader_id: req.leader_id,
        prev_log_index: req.prev_log_index,
        prev_log_term: req.prev_log_term,
        entries: req.entries.iter().map(log_entry_from_proto).collect(),
        leader_commit: req.leader_commit,
    }
}

pub fn append_entries_resp_to_proto(resp: &AppendEntriesResp) -> proto::AppendEntriesResponse {
    proto::AppendEntriesResponse {
        term: resp.term,
        success: resp.success,
        conflict_term: resp.conflict_term,
        conflict_index: resp.conflict_index,
    }
}

pub fn append_entries_resp_from_proto(resp: &proto::AppendEntriesResponse) -> AppendEntriesResp {
    AppendEntriesResp {
        term: resp.term,
        success: resp.success,
        conflict_term: resp.conflict_term,
        conflict_index: resp.conflict_index,
    }
}

// ---- RequestVote conversions ----

pub fn request_vote_req_to_proto(req: &RequestVoteReq) -> proto::RequestVoteRequest {
    proto::RequestVoteRequest {
        term: req.term,
        candidate_id: req.candidate_id,
        last_log_index: req.last_log_index,
        last_log_term: req.last_log_term,
    }
}

pub fn request_vote_req_from_proto(req: &proto::RequestVoteRequest) -> RequestVoteReq {
    RequestVoteReq {
        term: req.term,
        candidate_id: req.candidate_id,
        last_log_index: req.last_log_index,
        last_log_term: req.last_log_term,
    }
}

pub fn request_vote_resp_to_proto(resp: &RequestVoteResp) -> proto::RequestVoteResponse {
    proto::RequestVoteResponse {
        term: resp.term,
        vote_granted: resp.vote_granted,
    }
}

pub fn request_vote_resp_from_proto(resp: &proto::RequestVoteResponse) -> RequestVoteResp {
    RequestVoteResp {
        term: resp.term,
        vote_granted: resp.vote_granted,
    }
}

// ---- InstallSnapshot conversions ----

pub fn install_snapshot_req_to_proto(
    req: &InstallSnapshotReq,
) -> proto::InstallSnapshotRequest {
    proto::InstallSnapshotRequest {
        term: req.term,
        leader_id: req.leader_id,
        last_included_index: req.last_included_index,
        last_included_term: req.last_included_term,
        offset: req.offset,
        data: req.data.clone(),
        done: req.done,
    }
}

pub fn install_snapshot_req_from_proto(
    req: &proto::InstallSnapshotRequest,
) -> InstallSnapshotReq {
    InstallSnapshotReq {
        term: req.term,
        leader_id: req.leader_id,
        last_included_index: req.last_included_index,
        last_included_term: req.last_included_term,
        offset: req.offset,
        data: req.data.clone(),
        done: req.done,
    }
}

pub fn install_snapshot_resp_to_proto(
    resp: &InstallSnapshotResp,
) -> proto::InstallSnapshotResponse {
    proto::InstallSnapshotResponse { term: resp.term }
}

pub fn install_snapshot_resp_from_proto(
    resp: &proto::InstallSnapshotResponse,
) -> InstallSnapshotResp {
    InstallSnapshotResp { term: resp.term }
}
