#pragma once

#include <cstdint>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/constants.h"
#include "common/status.h"
#include "storage/persist/replica_meta_persist_engine.h"
#include "storage/raft/raft_background_task.h"
#include "storage/replica/replica.h"
#include "storage/runtime/storage_env.h"

namespace adviskv::storage {

class ReplicaManager {
public:
    explicit ReplicaManager(const ReplicaRuntimeOptions& runtime);
    ReplicaManager(const std::string& data_dir, int32_t raft_rpc_timeout_ms = K_DEFAULT_RAFT_RPC_TIMEOUT_MS);
    ~ReplicaManager();

    ReplicaPtr get_replica_by_id(const ReplicaID& replica_id) const;
    ReplicaPtr get_replica_by_shard(const ShardID& shard_id) const;
    Status add_replica(const ReplicaInitParam& param);
    Status delete_replica(const ReplicaID& replica_id);
    Status add_member(const ReplicaID& leader_replica_id, const PeerMember& member);
    Status remove_member(const ReplicaID& leader_replica_id, const ReplicaID& replica_id);
    std::vector<ReplicaPtr> get_replicas() const;
    const std::string& get_data_dir() const;
    void start_tick();
    void recover();

private:
    ReplicaInitParam fill_param_runtime_(ReplicaInitParam param) const;

    mutable std::shared_mutex mutex_;
    std::shared_ptr<StorageEnv> env_;
    std::unordered_map<ReplicaID, ReplicaPtr, ReplicaIDHash> replica_map_;
    std::unordered_map<ShardID, ReplicaID, ShardIDHash> shard_primary_index_;

    std::unique_ptr<RaftTickTask> raft_tick_task_;

    ReplicaRuntimeOptions runtime_options_;
    ReplicaMetaPersistEngine meta_persist_;
};

}  // namespace adviskv::storage
