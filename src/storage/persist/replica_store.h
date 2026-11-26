#pragma once

#include <memory>
#include <string>
#include <vector>

#include "common/model/model.h"
#include "common/status.h"
#include "storage/model/model.h"
#include "storage/persist/raft_meta_store.h"
#include "storage/persist/snapshot_store.h"
#include "storage/persist/wal_store.h"

namespace adviskv::storage {

class ReplicaStoreTestPeer;

class ReplicaStore {
public:
    ReplicaStore(const std::string& data_dir, const ReplicaID& replica_id);
    ~ReplicaStore();

    Status init();
    Status close();
    
    Status save(const RaftEffects& effects);

    struct RecoverResult {
        Optional<SnapshotData> snapshot;
        RaftMeta raft_meta;
        std::vector<LogEntry> wal_entries;
        bool need_recover{false};
    };
    Status recover(RecoverResult& result);
    Status write_snapshot_candidate(const SnapshotData& snapshot);
    Status publish_local_snapshot(LogIndex index, const std::vector<LogEntry>& retained, bool& published);
    Status append_snapshot_chunk(const InstallSnapshotParam& param);
    Status publish_received_snapshot(const InstallSnapshotParam& param, const std::vector<LogEntry>& retained,
                                     SnapshotData& snapshot);
    Status open_snapshot_reader(LogIndex index, Term term, std::unique_ptr<SnapshotFileReader>& reader) const;

private:
    friend class ReplicaStoreTestPeer;
    Status load_snapshot_(SnapshotData& snapshot, bool& exists) const;

    std::string data_dir_;
    std::string dir_path_;
    ReplicaID replica_id_;
    WalStore wal_;
    RaftMetaStore raft_meta_;
    SnapshotStore snapshot_;
};

}  // namespace adviskv::storage
