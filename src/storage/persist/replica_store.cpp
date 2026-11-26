#include "storage/persist/replica_store.h"

#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>

#include "common/define.h"
#include "common/log.h"
#include "common/path.h"
#include "common/status.h"
#include "storage/model/model.h"

namespace adviskv::storage {

ReplicaStore::ReplicaStore(const std::string& data_dir, const ReplicaID& replica_id)
        : data_dir_(data_dir),
          dir_path_(adviskv::replica_dir(data_dir, replica_id).string()),
          replica_id_(replica_id),
          wal_(adviskv::wal_file(dir_path_).string(), dir_path_),
          raft_meta_(adviskv::raft_meta_file(dir_path_).string()),
          snapshot_(adviskv::snapshot_file(dir_path_).string(), dir_path_) {}

ReplicaStore::~ReplicaStore() {
    Status status = close();
    if (status.fail()) {
        LOG_WARN("[ReplicaStore] ~ReplicaStore, close failed, status:{}", status.to_string());
    }
}

Status ReplicaStore::init() {
    if (data_dir_.empty()) {
        return Status::INVALID_ARGUMENT("persist engine init error: data_dir is epmty");
    }
    if (ReplicaID& id = replica_id_; id.replica_seq == -1 or id.shard_index == -1 or id.table_id == -1) {
        return Status::INVALID_ARGUMENT(
                fmt::format("persist engine init error: replica_id:{} invalid", replica_id_.to_string()));
    }

    try {
        std::filesystem::create_directories(dir_path_);
    } catch (const std::exception& e) {
        LOG_WARN("[ReplicaStore] init, persiste create directories failed: {}", dir_path_);
    }

    LOG_DEBUG("[ReplicaStore] init, dir_path_={}, wal_path={}, raft_meta_path={}, snapshot_path={}", dir_path_,
              adviskv::wal_file(dir_path_).string(), adviskv::raft_meta_file(dir_path_).string(),
              adviskv::snapshot_file(dir_path_).string());

    RETURN_IF_INVALID_STATUS(wal_.open())
    return Status::OK();
}

Status ReplicaStore::close() { return wal_.close(); }

Status ReplicaStore::recover(RecoverResult& result) {
    result = {};

    bool exists = false;
    SnapshotData snapshot;
    RETURN_IF_INVALID_STATUS(load_snapshot_(snapshot, exists))
    if (exists) result.snapshot = std::move(snapshot);
    const LogIndex snapshot_index = result.snapshot ? result.snapshot->header.apply_index : 0;

    RETURN_IF_INVALID_STATUS(raft_meta_.load(result.raft_meta))

    WalStore::RecoverResult wal_result;
    RETURN_IF_INVALID_STATUS(wal_.recover(snapshot_index, wal_result))
    result.wal_entries = std::move(wal_result.entries);
    result.need_recover = wal_result.need_recover;

    LOG_DEBUG("persist engine recover ok, snapshot_index:{}, need_recover:{}", snapshot_index, result.need_recover);
    return Status::OK();
}

Status ReplicaStore::save(const RaftEffects& effects) {
    if (effects.entries_to_rewrite.has_value() && !effects.entries_to_append.empty()) {
        return Status::INVALID_ARGUMENT("cannot both rewrite and append");
    }
    if (effects.hard_state.has_value()) {
        RETURN_IF_INVALID_STATUS(raft_meta_.save(*effects.hard_state))
    }
    if (effects.entries_to_rewrite.has_value()) {
        RETURN_IF_INVALID_STATUS(wal_.rewrite(*effects.entries_to_rewrite))
    }
    if (!effects.entries_to_append.empty()) {
        RETURN_IF_INVALID_STATUS(wal_.append_batch(effects.entries_to_append))
    }
    return Status::OK();
}

Status ReplicaStore::load_snapshot_(SnapshotData& snapshot, bool& exists) const {
    snapshot = {};
    std::unique_ptr<SnapshotFileReader> reader;
    RETURN_IF_INVALID_STATUS(snapshot_.open_reader(reader, exists))
    if (!exists) return Status::OK();
    snapshot.header = reader->header();
    RETURN_IF_INVALID_STATUS(reader->for_each_kv([&](const Key& key, const Value& value) {
        snapshot.kvs.emplace_back(key, value);
        return Status::OK();
    }))
    return reader->for_each_request([&](const RequestRecord& record) {
        snapshot.request_records.push_back(record);
        return Status::OK();
    });
}

Status ReplicaStore::write_snapshot_candidate(const SnapshotData& snapshot) {
    return snapshot_.write_local_snapshot_candidate(snapshot);
}

Status ReplicaStore::publish_local_snapshot(LogIndex index, const std::vector<LogEntry>& retained, bool& published) {
    RETURN_IF_INVALID_STATUS(snapshot_.publish_local_snapshot(index, published))
    return published ? wal_.rewrite(retained) : Status::OK();
}

Status ReplicaStore::append_snapshot_chunk(const InstallSnapshotParam& param) {
    return snapshot_.append_snapshot_chunk(param);
}

Status ReplicaStore::publish_received_snapshot(const InstallSnapshotParam& param, const std::vector<LogEntry>& retained,
                                               SnapshotData& snapshot) {
    RETURN_IF_INVALID_STATUS(snapshot_.finish_snapshot_receive(param))
    RETURN_IF_INVALID_STATUS(wal_.rewrite(retained))
    bool exists = false;
    RETURN_IF_INVALID_STATUS(load_snapshot_(snapshot, exists))
    return exists ? Status::OK() : Status::ERROR("published snapshot is unreadable");
}

Status ReplicaStore::open_snapshot_reader(LogIndex index, Term term,
                                          std::unique_ptr<SnapshotFileReader>& reader) const {
    bool exists = false;
    RETURN_IF_INVALID_STATUS(snapshot_.open_reader(reader, exists))
    if (!exists || !reader) return Status::ERROR("no local snapshot to send");
    return snapshot_.verify_header(*reader, index, term);
}

}  // namespace adviskv::storage
