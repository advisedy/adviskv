#pragma once

#include <memory>

#include "common/model/model.h"
#include "storage/engine/kv_engine.h"
#include "storage/model/model.h"
#include "storage/raft/state_machine/request_history.h"

namespace adviskv::storage {

class KvStateMachine {
public:
    explicit KvStateMachine(EngineType engine_type);

    ApplyResult apply(const LogEntry& entry);
    Status restore(const SnapshotData& snapshot);
    Status get(const Key& key, Value& value) const;
    Status capture_snapshot(SnapshotData& snapshot) const;

    Status find_request(const std::string& request_id, RequestRecord& record) const;

private:
    friend class KvStateMachineTestPeer;
    std::unique_ptr<KVEngine> engine_;
    RequestHistory request_history_;
};

}  // namespace adviskv::storage
