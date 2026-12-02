#include "storage/runtime/raft_transport.h"

#include <utility>

#include <fmt/format.h>
#include <grpcpp/create_channel.h>

#include "common/func.h"
#include "common/log.h"
#include "common/metrics/metrics.h"
#include "common/pause_point.h"
#include "storage/proto/codec.h"
#include "storage/runtime/raft_partition.h"

namespace adviskv::storage {

template <typename Result, typename Callback, typename Work>
void RaftTransport::submit_rpc_(Callback on_done, Work&& work) {
    auto shared_cb = std::make_shared<Callback>(std::move(on_done));
    bool submitted = rpc_pool_.submit([shared_cb, work = std::forward<Work>(work)]() mutable {
        Result result;
        Status status = work(result);
        if (*shared_cb) {
            (*shared_cb)(status, result);
        }
    });
    if (!submitted && *shared_cb) {
        (*shared_cb)(Status::ERROR("raft rpc workers are not started"), Result{});
    }
}

RaftTransport::RaftTransport(int32_t timeout_ms, SnapshotChunkSender snapshot_chunk_sender)
        : timeout_ms_(timeout_ms > 0 ? timeout_ms : K_DEFAULT_RAFT_RPC_TIMEOUT_MS),
          snapshot_chunk_sender_(std::move(snapshot_chunk_sender)) {}

RaftTransport::~RaftTransport() { stop(); }

void RaftTransport::start(size_t worker_count) { rpc_pool_.start(worker_count); }

void RaftTransport::stop() { rpc_pool_.stop(); }

void RaftTransport::send_request_vote(const PeerMember& target, const RequestVoteParam& param, VoteCallback on_done) {
    submit_rpc_<RequestVoteResult>(std::move(on_done), [this, target, param](RequestVoteResult& result) {
        ADVISKV_METRICS_TIMER("storage_raft_flush_messages_request_vote");
        Status status = grpc_request_vote_(target, param, result);
        if (status.fail()) {
            LOG_WARN("[RaftTransport] send_request_vote failed: {}", status.msg());
        }
        return status;
    });
}

void RaftTransport::send_pre_vote(const PeerMember& target, const PreVoteParam& param, PreVoteCallback on_done) {
    submit_rpc_<PreVoteResult>(std::move(on_done), [this, target, param](PreVoteResult& result) {
        ADVISKV_METRICS_TIMER("storage_raft_flush_messages_pre_vote");
        Status status = grpc_pre_vote_(target, param, result);
        if (status.fail()) {
            LOG_WARN("[RaftTransport] send_pre_vote failed: {}", status.msg());
        }
        return status;
    });
}

void RaftTransport::send_append_entries(const PeerMember& target, const AppendEntriesParam& param,
                                        AppendCallback on_done) {
    submit_rpc_<AppendEntriesResult>(std::move(on_done), [this, target, param](AppendEntriesResult& result) {
        ADVISKV_METRICS_TIMER("storage_raft_append_entries_rpc");
        ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_request");
        if (param.entries.empty()) {
            ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_heartbeat");
        } else {
            ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_log");
            ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_entry",
                                    static_cast<int64_t>(param.entries.size()));
        }

        Status status = grpc_append_entries_(target, param, result);
        if (status.fail()) {
            ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_failure");
            LOG_WARN("storage raft append entries failed, status:{}", status.to_string());
        } else {
            ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_success");
            if (result.success) {
                ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_accepted");
            } else {
                ADVISKV_METRICS_COUNTER("storage_raft_append_entries_rpc_rejected");
            }
        }
        return status;
    });
}

void RaftTransport::send_install_snapshot(const PeerMember& target, const InstallSnapshotParam& param,
                                          std::unique_ptr<SnapshotFileReader> reader, SnapshotCallback on_done) {
    if (!reader) {
        if (on_done) {
            on_done(Status::ERROR("snapshot reader is null"), InstallSnapshotResult{});
        }
        return;
    }

    std::shared_ptr<SnapshotFileReader> shared_reader(std::move(reader));
    submit_rpc_<InstallSnapshotResult>(
            std::move(on_done), [this, target, param, shared_reader](InstallSnapshotResult& result) {
                ADVISKV_METRICS_TIMER("storage_raft_flush_messages_install_snapshot");
                Status status = send_install_snapshot_sync(target, param, *shared_reader, result);
                if (status.fail()) {
                    LOG_WARN("storage raft send install snapshot failed, status:{}", status.to_string());
                }
                return status;
            });
}

Status RaftTransport::send_install_snapshot_sync(const PeerMember& target, const InstallSnapshotParam& param,
                                                 const SnapshotFileReader& reader,
                                                 InstallSnapshotResult& result) const {
    LOG_INFO("[RaftTransport] replica_id:{}, start to send install snapshot to replica_id:{}, snapshot_index:{}, snapshot_term:{}",
             param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.snapshot_index,
             param.snapshot_term);

    uint64_t offset = 0;
    result = InstallSnapshotResult{};
    result.term = param.term;
    result.status = Status::OK();

    while (true) {
        std::string data;
        bool eof = false;
        RETURN_IF_INVALID_STATUS(reader.read_chunk(offset, K_RAFT_SNAPSHOT_CHUNK_BYTES, data, eof))

        InstallSnapshotParam chunk_param = param;
        chunk_param.offset = offset;
        chunk_param.data = data;
        chunk_param.done = eof;

        if (offset == 0) {
            testhook::pause_point("raft_sender.after_first_chunk");
        }

        Status status = snapshot_chunk_sender_
                                ? snapshot_chunk_sender_(target, chunk_param, timeout_ms_, result)
                                : grpc_install_snapshot_chunk_(target, chunk_param, result);
        RETURN_IF_INVALID_STATUS(status)
        if (result.status.fail()) {
            LOG_WARN("[RaftTransport] replica_id:{}, install snapshot chunk rejected, status:{}",
                     param.from_replica_id.to_string(), result.status.to_string());
            return Status::OK();
        }

        if (eof) {
            result.status = Status::OK();
            break;
        }
        offset += data.size();
    }

    LOG_INFO("[RaftTransport] replica_id:{}, finish send install snapshot to replica_id:{}, snapshot_index:{}, snapshot_term:{}",
             param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.snapshot_index,
             param.snapshot_term);
    return Status::OK();
}

Status RaftTransport::grpc_request_vote_(const PeerMember& target, const RequestVoteParam& param,
                                        RequestVoteResult& result) const {
    if (testhook::raft_partitioned(param.from_replica_id, param.to_replica_id)) {
        return Status::RPC_ERROR("raft link partitioned");
    }
    rpc::RequestVoteRequest request;
    codec::encode(param, request);

    rpc::RequestVoteResponse response;
    grpc::ClientContext context;
    context.set_deadline(func::get_system_clock_now() + Milliseconds(timeout_ms_));

    grpc::Status grpc_status = stub_for_(target)->RequestVote(&context, request, &response);
    if (!grpc_status.ok()) {
        LOG_WARN(
                "[RaftTransport] request_vote failed, target:{}, from:{}, to:{}, term:{}, "
                "last_log_index:{}, last_log_term:{}, grpc_code:{}, grpc_message:{}, grpc_details:{}",
                target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
                param.last_log_index, param.last_log_term, static_cast<int>(grpc_status.error_code()),
                grpc_status.error_message(), grpc_status.error_details());
        return Status::RPC_ERROR(fmt::format("grpc failed: {}", grpc_status.error_message()));
    }

    codec::decode(response, result);
    LOG_DEBUG(
            "[RaftTransport] request_vote response, target:{}, from:{}, to:{}, request_term:{}, "
            "response_term:{}, vote_granted:{}",
            target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
            result.term, result.vote_granted);
    return Status::OK();
}

Status RaftTransport::grpc_pre_vote_(const PeerMember& target, const PreVoteParam& param, PreVoteResult& result) const {
    if (testhook::raft_partitioned(param.from_replica_id, param.to_replica_id)) {
        return Status::RPC_ERROR("raft link partitioned");
    }
    rpc::PreVoteRequest request;
    codec::encode(param, request);

    rpc::PreVoteResponse response;
    grpc::ClientContext context;
    context.set_deadline(func::get_system_clock_now() + Milliseconds(timeout_ms_));

    grpc::Status grpc_status = stub_for_(target)->PreVote(&context, request, &response);
    if (!grpc_status.ok()) {
        LOG_WARN(
                "[RaftTransport] pre_vote failed, target:{}, from:{}, to:{}, term:{}, "
                "last_log_index:{}, last_log_term:{}, grpc_code:{}, grpc_message:{}",
                target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
                param.last_log_index, param.last_log_term, static_cast<int>(grpc_status.error_code()),
                grpc_status.error_message());
        return Status::RPC_ERROR(fmt::format("grpc failed: {}", grpc_status.error_message()));
    }

    codec::decode(response, result);
    LOG_DEBUG(
            "[RaftTransport] pre_vote response, target:{}, from:{}, to:{}, request_term:{}, "
            "response_term:{}, vote_granted:{}",
            target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
            result.term, result.vote_granted);
    return Status::OK();
}

Status RaftTransport::grpc_append_entries_(const PeerMember& target, const AppendEntriesParam& param,
                                          AppendEntriesResult& result) const {
    if (testhook::raft_partitioned(param.from_replica_id, param.to_replica_id)) {
        return Status::RPC_ERROR("raft link partitioned");
    }
    rpc::AppendEntriesRequest request;
    codec::encode(param, request);

    rpc::AppendEntriesResponse response;
    grpc::ClientContext context;
    context.set_deadline(func::get_system_clock_now() + Milliseconds(timeout_ms_));

    grpc::Status grpc_status = stub_for_(target)->AppendEntries(&context, request, &response);
    if (!grpc_status.ok()) {
        LOG_WARN(
                "[RaftTransport] append_entries failed, target:{}, from:{}, to:{}, term:{}, "
                "prev_log_index:{}, prev_log_term:{}, leader_commit:{}, entries_size:{}, grpc_code:{}, "
                "grpc_message:{}, grpc_details:{}",
                target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
                param.prev_log_index, param.prev_log_term, param.leader_commit, param.entries.size(),
                static_cast<int>(grpc_status.error_code()), grpc_status.error_message(), grpc_status.error_details());
        return Status::RPC_ERROR(grpc_status.error_message());
    }

    codec::decode(response, result);
    LOG_DEBUG(
            "[RaftTransport] append_entries response, target:{}, from:{}, to:{}, request_term:{}, "
            "response_term:{}, success:{}, last_log_index:{}, entries_size:{}",
            target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
            result.term, result.success, result.last_log_index, param.entries.size());
    return Status::OK();
}

Status RaftTransport::grpc_install_snapshot_chunk_(const PeerMember& target, const InstallSnapshotParam& param,
                                                  InstallSnapshotResult& result) const {
    if (testhook::raft_partitioned(param.from_replica_id, param.to_replica_id)) {
        return Status::RPC_ERROR("raft link partitioned");
    }
    rpc::InstallSnapshotRequest request;
    codec::encode(param, request);

    rpc::InstallSnapshotResponse response;
    grpc::ClientContext context;
    context.set_deadline(func::get_system_clock_now() + Milliseconds(timeout_ms_));

    grpc::Status grpc_status = stub_for_(target)->InstallSnapshot(&context, request, &response);
    if (!grpc_status.ok()) {
        LOG_WARN(
                "[RaftTransport] install_snapshot_chunk failed, target:{}, from:{}, to:{}, term:{}, "
                "snapshot_index:{}, snapshot_term:{}, offset:{}, data_size:{}, done:{}, grpc_code:{}, "
                "grpc_message:{}, grpc_details:{}",
                target.to_string(), param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term,
                param.snapshot_index, param.snapshot_term, param.offset, param.data.size(), param.done,
                static_cast<int>(grpc_status.error_code()), grpc_status.error_message(), grpc_status.error_details());
        return Status::RPC_ERROR(grpc_status.error_message());
    }

    codec::decode(response, result);
    return Status::OK();
}

rpc::StorageService::StubInterface* RaftTransport::stub_for_(const PeerMember& member) const {
    const std::string target = member.endpoint.ip + ":" + std::to_string(member.endpoint.port);
    std::scoped_lock lock(stub_mutex_);
    auto it = stub_pool_.find(target);
    if (it != stub_pool_.end()) {
        return it->second.get();
    }

    LOG_DEBUG("[RaftTransport] create raft rpc stub, target:{}", target);
    auto channel = grpc::CreateChannel(target, grpc::InsecureChannelCredentials());
    auto stub = rpc::StorageService::NewStub(channel);
    auto* raw = stub.get();
    stub_pool_[target] = std::move(stub);
    return raw;
}

}  // namespace adviskv::storage
