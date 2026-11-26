#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include <grpcpp/grpcpp.h>

#include "common/constants.h"
#include "common/define.h"
#include "common/status.h"
#include "common/thread_pool.h"
#include "storage.grpc.pb.h"
#include "storage/model/model.h"
#include "storage/persist/snapshot_store.h"

namespace adviskv::storage {

class RaftTransport {
public:
    using VoteCallback = std::function<void(const Status&, const RequestVoteResult&)>;
    using PreVoteCallback = std::function<void(const Status&, const PreVoteResult&)>;
    using AppendCallback = std::function<void(const Status&, const AppendEntriesResult&)>;
    using SnapshotCallback = std::function<void(const Status&, const InstallSnapshotResult&)>;
    using SnapshotChunkSender =
            std::function<Status(const PeerMember&, const InstallSnapshotParam&, int32_t, InstallSnapshotResult&)>;

    explicit RaftTransport(int32_t timeout_ms = K_DEFAULT_RAFT_RPC_TIMEOUT_MS,
                           SnapshotChunkSender snapshot_chunk_sender = {});
    ~RaftTransport();

    DISALLOW_COPY_AND_ASSIGN(RaftTransport)

    void start(size_t worker_count = K_STORAGE_RAFT_RPC_WORKER_COUNT);
    void stop();

    void send_request_vote(const PeerMember& target, const RequestVoteParam& param, VoteCallback on_done);
    void send_pre_vote(const PeerMember& target, const PreVoteParam& param, PreVoteCallback on_done);
    void send_append_entries(const PeerMember& target, const AppendEntriesParam& param, AppendCallback on_done);
    void send_install_snapshot(const PeerMember& target, const InstallSnapshotParam& param,
                               std::unique_ptr<SnapshotFileReader> reader, SnapshotCallback on_done);

    Status send_install_snapshot_sync(const PeerMember& target, const InstallSnapshotParam& param,
                                      const SnapshotFileReader& reader, InstallSnapshotResult& result) const;

private:
    template <typename Result, typename Callback, typename Work>
    void submit_rpc_(Callback on_done, Work&& work);

    Status grpc_request_vote_(const PeerMember& target, const RequestVoteParam& param, RequestVoteResult& result) const;
    Status grpc_pre_vote_(const PeerMember& target, const PreVoteParam& param, PreVoteResult& result) const;
    Status grpc_append_entries_(const PeerMember& target, const AppendEntriesParam& param,
                               AppendEntriesResult& result) const;
    Status grpc_install_snapshot_chunk_(const PeerMember& target, const InstallSnapshotParam& param,
                                       InstallSnapshotResult& result) const;

    rpc::StorageService::StubInterface* stub_for_(const PeerMember& member) const;

    int32_t timeout_ms_{K_DEFAULT_RAFT_RPC_TIMEOUT_MS};
    SnapshotChunkSender snapshot_chunk_sender_;
    ThreadPool rpc_pool_;
    mutable std::mutex stub_mutex_;
    mutable std::unordered_map<std::string, std::unique_ptr<rpc::StorageService::StubInterface>> stub_pool_;
};

}  // namespace adviskv::storage
