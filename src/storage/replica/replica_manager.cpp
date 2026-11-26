#include "storage/replica/replica_manager.h"

#include <filesystem>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <vector>

#include <fmt/format.h>

#include "common/constants.h"
#include "common/define.h"
#include "common/log.h"
#include "common/model/model.h"
#include "common/status.h"
#include "storage/model/param.h"
#include "storage/replica/replica.h"

namespace adviskv::storage {

ReplicaManager::ReplicaManager(const ReplicaRuntimeOptions& runtime)
        : env_(std::make_shared<StorageEnv>(StorageEnvOptions{
                  K_STORAGE_REPLICA_WORKER_COUNT,
                  K_STORAGE_SNAPSHOT_IO_WORKER_COUNT,
                  K_STORAGE_RAFT_RPC_WORKER_COUNT,
                  runtime.raft_rpc_timeout_ms,
          })),
          runtime_options_(runtime),
          meta_persist_(runtime_options_.data_dir) {}

ReplicaManager::ReplicaManager(const std::string& data_dir, int32_t raft_rpc_timeout_ms)
        : ReplicaManager(ReplicaRuntimeOptions{data_dir, raft_rpc_timeout_ms}) {}

ReplicaManager::~ReplicaManager() {
    if (raft_tick_task_) {
        raft_tick_task_->stop();
    }
}

ReplicaPtr ReplicaManager::get_replica_by_id(const ReplicaID& replica_id) const {
    std::shared_lock locker(mutex_);
    auto it = replica_map_.find(replica_id);
    if (it == replica_map_.end()) {
        return nullptr;
    }
    return it->second;
}

ReplicaPtr ReplicaManager::get_replica_by_shard(const ShardID& shard_id) const {
    std::shared_lock locker(mutex_);

    auto shard_it = shard_primary_index_.find(shard_id);
    if (shard_it == shard_primary_index_.end()) {
        return nullptr;
    }

    auto replica_it = replica_map_.find(shard_it->second);
    if (replica_it == replica_map_.end()) {
        return nullptr;
    }
    return replica_it->second;
}

Status ReplicaManager::add_replica(const ReplicaInitParam& param) {
    ReplicaInitParam filled_param = fill_param_runtime(param);
    const ReplicaID replica_id = param.replica_id;
    ShardID shard_id{replica_id.table_id, replica_id.shard_index};
    std::unique_lock locker(mutex_);

    if (replica_map_.count(replica_id)) {
        LOG_INFO("[ReplicaManager] add_replica: replica already exists, return OK, replica_id:{}, endpoint:{}",
                 replica_id.to_string(), param.local_endpoint.to_string());
        return Status::OK();
    }

    if (shard_primary_index_.count(shard_id)) {
        return Status{StatusCode::ALREADY_EXIST,
                      fmt::format("shard already exists on current node, table_id: {}, shard_index: {}",
                                  shard_id.table_id, shard_id.shard_index)};
    }

    auto replica = std::make_shared<Replica>();
    RETURN_IF_INVALID_STATUS(replica->open(filled_param, env_))

    ReplicaMetaPayload payload;
    payload.init_param = filled_param;
    Status save_status = meta_persist_.save_replica_meta(payload);
    if (save_status.fail()) {
        replica->shutdown();
        return save_status;
    }

    shard_primary_index_.insert({shard_id, replica_id});
    replica_map_.insert({replica_id, std::move(replica)});
    return Status::OK();
}

Status ReplicaManager::delete_replica(const ReplicaID& replica_id) {
    std::unique_lock locker(mutex_);

    if (auto it = replica_map_.find(replica_id); it != replica_map_.end()) {
        it->second->shutdown();
        ShardID shard_id = it->second->get_shard_id();
        shard_primary_index_.erase(shard_id);
        replica_map_.erase(it);
    }

    return meta_persist_.delete_replica_data(replica_id);
}

Status ReplicaManager::add_member(const ReplicaID& leader_replica_id, const PeerMember& member) {
    ReplicaPtr replica = get_replica_by_id(leader_replica_id);
    if (!replica) {
        return Status{StatusCode::REPLICA_NOT_FOUND, "leader replica not found"};
    }
    return replica->add_member(member);
}

Status ReplicaManager::remove_member(const ReplicaID& leader_replica_id, const ReplicaID& replica_id) {
    ReplicaPtr replica = get_replica_by_id(leader_replica_id);
    if (!replica) {
        return Status{StatusCode::REPLICA_NOT_FOUND, "leader replica not found"};
    }
    return replica->remove_member(replica_id);
}

std::vector<ReplicaPtr> ReplicaManager::get_replicas() const {
    std::shared_lock locker(mutex_);
    std::vector<ReplicaPtr> replicas;
    replicas.reserve(replica_map_.size());
    for (const auto& [_, replica] : replica_map_) {
        replicas.emplace_back(replica);
    }
    return replicas;
}

void ReplicaManager::start_tick() {
    raft_tick_task_ = std::make_unique<RaftTickTask>(this);
    raft_tick_task_->start(Milliseconds(K_RAFT_TICK_INTERVAL_MS));
}

void ReplicaManager::recover() {
    std::unique_lock locker(mutex_);
    try {
        std::filesystem::create_directories(runtime_options_.data_dir);
    } catch (const std::filesystem::filesystem_error& e) {
        LOG_WARN("create replica manager data dir failed: {}", e.what());
    }

    std::vector<std::filesystem::path> meta_paths = meta_persist_.scan_replica_meta_files();
    for (const auto& meta_path : meta_paths) {
        ReplicaMetaPayload payload;
        Status status = meta_persist_.load_replica_meta(meta_path, payload);
        if (status.fail()) {
            LOG_WARN("load replica meta failed, path={}, msg={}", meta_path.string(), status.msg());
            continue;
        }
        ReplicaInitParam param = fill_param_runtime(payload.init_param);
        ShardID shard_id{param.replica_id.table_id, param.replica_id.shard_index};
        if (replica_map_.count(param.replica_id) || shard_primary_index_.count(shard_id)) {
            continue;
        }

        auto replica = std::make_shared<Replica>();
        status = replica->open(param, env_);
        if (status.fail()) {
            LOG_WARN("open recovered replica failed, path={}, msg={}", meta_path.string(), status.msg());
            continue;
        }
        replica_map_[param.replica_id] = std::move(replica);
        shard_primary_index_[shard_id] = param.replica_id;
    }
    LOG_INFO("all replicas recovered");
}

ReplicaInitParam ReplicaManager::fill_param_runtime_(ReplicaInitParam param) const {
    param.runtime = runtime_options_;
    return param;
}

const std::string& ReplicaManager::get_data_dir() const { return runtime_options_.data_dir; }

}  // namespace adviskv::storage