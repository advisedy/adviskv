#pragma once

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/completion.h"
#include "common/optional.h"
#include "common/published_view.h"
#include "storage/persist/replica_meta_persist_engine.h"
#include "storage/raft/raft_background_task.h"
#include "storage/replica/replica.h"
#include "storage/runtime/replica_executor.h"
#include "storage/runtime/storage_env.h"

namespace adviskv::storage {

struct ReplicaView : ReplicaSummary {
    ReplicaID replica_id;
    ShardID shard_id;
    ReplicaStatus status{ReplicaStatus::INITIALIZING};
};

class ReplicaManagerTestPeer;

class ReplicaManager {
    friend class ReplicaManagerTestPeer;

public:
    explicit ReplicaManager(const ReplicaRuntimeOptions& runtime);
    ReplicaManager(const std::string& data_dir, int32_t raft_rpc_timeout_ms = K_DEFAULT_RAFT_RPC_TIMEOUT_MS);
    ~ReplicaManager();

    Status put(const ReplicaID& id, const PutParam& param);
    Status get(const ReplicaID& id, const GetParam& param, Value& value);
    Status del(const ReplicaID& id, const DelParam& param);
    Status handle_request_vote(const ReplicaID& id, const RequestVoteParam& param, RequestVoteResult& result);
    Status handle_pre_vote(const ReplicaID& id, const PreVoteParam& param, PreVoteResult& result);
    Status handle_append_entries(const ReplicaID& id, const AppendEntriesParam& param, AppendEntriesResult& result);
    Status handle_install_snapshot(const ReplicaID& id, const InstallSnapshotParam& param,
                                   InstallSnapshotResult& result);
    Status add_replica(const ReplicaInitParam& param);
    Status delete_replica(const ReplicaID& id);
    Status add_member(const ReplicaID& id, const PeerMember& member);
    Status remove_member(const ReplicaID& id, const ReplicaID& member);
    Optional<ReplicaView> get_replica_view(const ReplicaID& id) const;
    Optional<ReplicaView> get_replica_view_by_shard(const ShardID& shard) const;
    std::vector<ReplicaView> list_replica_views() const;
    const std::string& get_data_dir() const;
    void start_tick();
    void tick();
    void recover();

private:
    class Slot : public std::enable_shared_from_this<Slot> {
        friend class ReplicaManagerTestPeer;

    public:
        Slot(const ReplicaInitParam& param, std::shared_ptr<StorageEnv> env);
        ~Slot();
        Status open();
        Status submit_write(WriteProposal proposal);
        Status get(const GetParam& param, Value& value);
        Status handle_request_vote(const RequestVoteParam& param, RequestVoteResult& result);
        Status handle_pre_vote(const PreVoteParam& param, PreVoteResult& result);
        Status handle_append_entries(const AppendEntriesParam& param, AppendEntriesResult& result);
        Status handle_install_snapshot(const InstallSnapshotParam& param, InstallSnapshotResult& result);
        Status add_member(const PeerMember& member);
        Status remove_member(const ReplicaID& member);
        void tick();
        ReplicaView get_view() const;
        void stop_accepting();
        void shutdown();

    private:
        enum class State { INITIALIZING, RUNNING, STOPPED, FAULTED };
        Status ensure_running_() const;
        Status ensure_serving_() const;
        Status closed_status_() const;
        Status run_and_wait_(const std::function<ReplicaOutputWith<Status>(Replica&)>& action);
        bool post_(std::function<ReplicaOutput(Replica&)> action);
        void deliver_(ReplicaOutput output);
        void publish_(const ReplicaSummary& summary);
        void send_(OutboundRaftMessage outbound);
        void write_snapshot_(SnapshotWriteTask task);
        void begin_io_();
        void end_io_();

        ReplicaID id;
        std::shared_ptr<StorageEnv> env;
        Replica replica;
        ReplicaExecutor executor;
        std::atomic<State> state{State::INITIALIZING};
        PublishedView<ReplicaView> view;
        std::mutex shutdown_mutex;
        std::mutex io_mutex;
        std::condition_variable io_cv;
        size_t inflight_io{0};
    };
    std::shared_ptr<Slot> find_slot_(const ReplicaID& id) const;
    ReplicaInitParam fill_param_runtime_(ReplicaInitParam param) const;

    mutable std::shared_mutex mutex_;
    std::shared_ptr<StorageEnv> env_;
    std::unordered_map<ReplicaID, std::shared_ptr<Slot>, ReplicaIDHash> replica_map_;
    std::unordered_map<ShardID, ReplicaID, ShardIDHash> shard_primary_index_;
    std::unordered_set<ReplicaID, ReplicaIDHash> deleting_replicas_;
    std::unordered_set<ShardID, ShardIDHash> deleting_shards_;
    std::unique_ptr<RaftTickTask> raft_tick_task_;
    ReplicaRuntimeOptions runtime_options_;
    ReplicaMetaPersistEngine meta_persist_;
};

}  // namespace adviskv::storage
