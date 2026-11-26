#pragma once

#include <utility>

#include "common/proto/codec.h"
#include "storage/model/model.h"

namespace adviskv::codec {

namespace raft_codec_detail {

template <typename Param, typename Request>
inline void encode_request_header(const Param& in, Request& out) {
    encode(in.from_replica_id, *out.mutable_from());
    encode(in.to_replica_id, *out.mutable_to());
    out.set_term(in.term);
}

template <typename Request, typename Param>
inline Status decode_request_header(const Request& in, Param& out) {
    if (!decode(in.to(), out.to_replica_id)) return Status::INVALID_ARGUMENT("to replica_id is not valid");
    if (!decode(in.from(), out.from_replica_id)) return Status::INVALID_ARGUMENT("from replica_id is not valid");
    out.term = in.term();
    return Status::OK();
}

template <typename Request>
inline void encode_vote_request(const storage::RequestVoteParam& in, Request& out) {
    encode_request_header(in, out);
    out.set_last_log_index(in.last_log_index);
    out.set_last_log_term(in.last_log_term);
}

template <typename Request>
inline Status decode_vote_request(const Request& in, storage::RequestVoteParam& out) {
    RETURN_IF_INVALID_STATUS(decode_request_header(in, out))
    out.last_log_index = in.last_log_index();
    out.last_log_term = in.last_log_term();
    return Status::OK();
}

template <typename Response>
inline void encode_vote_response(const storage::RequestVoteResult& in, Response& out) {
    out.set_term(in.term);
    out.set_vote_granted(in.vote_granted);
}

template <typename Response>
inline void decode_vote_response(const Response& in, storage::RequestVoteResult& out) {
    out = {in.term(), in.vote_granted()};
}

}

inline void encode(const storage::RequestVoteParam& in, rpc::RequestVoteRequest& out) {
    raft_codec_detail::encode_vote_request(in, out);
}

inline Status decode(const rpc::RequestVoteRequest& in, storage::RequestVoteParam& out) {
    return raft_codec_detail::decode_vote_request(in, out);
}

inline void encode(const storage::PreVoteParam& in, rpc::PreVoteRequest& out) {
    raft_codec_detail::encode_vote_request(in, out);
}

inline Status decode(const rpc::PreVoteRequest& in, storage::PreVoteParam& out) {
    return raft_codec_detail::decode_vote_request(in, out);
}

inline void encode(const storage::RequestVoteResult& in, rpc::RequestVoteResponse& out) {
    raft_codec_detail::encode_vote_response(in, out);
}

inline void decode(const rpc::RequestVoteResponse& in, storage::RequestVoteResult& out) {
    raft_codec_detail::decode_vote_response(in, out);
}

inline void encode(const storage::PreVoteResult& in, rpc::PreVoteResponse& out) {
    raft_codec_detail::encode_vote_response(in, out);
}

inline void decode(const rpc::PreVoteResponse& in, storage::PreVoteResult& out) {
    raft_codec_detail::decode_vote_response(in, out);
}

inline void encode(const storage::AppendEntriesParam& in, rpc::AppendEntriesRequest& out) {
    raft_codec_detail::encode_request_header(in, out);
    out.set_prev_log_index(in.prev_log_index);
    out.set_prev_log_term(in.prev_log_term);
    out.set_leader_commit(in.leader_commit);
    out.clear_entries();
    for (const LogEntry& entry : in.entries) {
        encode(entry, *out.add_entries());
    }
}

inline Status decode(const rpc::AppendEntriesRequest& in, storage::AppendEntriesParam& out) {
    out = {};
    RETURN_IF_INVALID_STATUS(raft_codec_detail::decode_request_header(in, out))
    out.prev_log_index = in.prev_log_index();
    out.prev_log_term = in.prev_log_term();
    out.leader_commit = in.leader_commit();
    out.entries.reserve(in.entries_size());
    for (const auto& entry_pb : in.entries()) {
        LogEntry entry;
        if (!decode(entry_pb, entry)) return Status::INVALID_ARGUMENT("invalid log entry");
        out.entries.push_back(std::move(entry));
    }
    return Status::OK();
}

inline void encode(const storage::AppendEntriesResult& in, rpc::AppendEntriesResponse& out) {
    out.set_success(in.success);
    out.set_term(in.term);
    out.set_last_log_index(in.last_log_index);
}

inline void decode(const rpc::AppendEntriesResponse& in, storage::AppendEntriesResult& out) {
    out = {in.term(), in.success(), in.last_log_index()};
}

inline void encode(const storage::InstallSnapshotParam& in, rpc::InstallSnapshotRequest& out) {
    raft_codec_detail::encode_request_header(in, out);
    out.set_apply_index(in.snapshot_index);
    out.set_apply_term(in.snapshot_term);
    out.set_offset(in.offset);
    out.set_data(in.data);
    out.set_done(in.done);
}

inline Status decode(const rpc::InstallSnapshotRequest& in, storage::InstallSnapshotParam& out) {
    RETURN_IF_INVALID_STATUS(raft_codec_detail::decode_request_header(in, out))
    out.snapshot_index = in.apply_index();
    out.snapshot_term = in.apply_term();
    out.offset = in.offset();
    out.data = in.data();
    out.done = in.done();
    return Status::OK();
}

inline void encode(const storage::InstallSnapshotResult& in, rpc::InstallSnapshotResponse& out) {
    encode(in.status, *out.mutable_base_rsp());
    out.set_term(in.term);
    out.set_snapshot_watermark(in.status.ok() ? in.snapshot_watermark : 0);
}

inline void decode(const rpc::InstallSnapshotResponse& in, storage::InstallSnapshotResult& out) {
    out = {in.term(), base_rsp_to_status(in.base_rsp()), in.snapshot_watermark()};
}

}
