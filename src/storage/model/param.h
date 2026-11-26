#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.h"
#include "common/model/model.h"
#include "common/status.h"

namespace adviskv::storage {

using WriteCallback = std::function<void(const Status&)>;
using ReadCallback = std::function<void(const Status&, Value)>;

struct WriteProposal {
    WriteOpType op{WriteOpType::NONE};
    Key key;
    Value value;
    Value expected;
    std::string request_id;

    LogEntry to_log_entry() const {
        LogEntry entry;
        entry.op_type = op;
        entry.key = key;
        entry.value = value;
        entry.expected = expected;
        entry.request_id = request_id;
        return entry;
    }
};

struct WriteRequest {
    WriteProposal proposal;
    WriteCallback callback;
};

struct PutParam {
    const Key& key;
    const Value& value;
    std::string request_id{};

    Status validate() const {
        if (request_id.empty()) {
            return Status::INVALID_ARGUMENT("request_id is required for put");
        }
        return Status::OK();
    }
};

struct GetParam {
    const Key& key;
    Status validate() const { return Status::OK(); }
};

struct DelParam {
    const Key& key;
    std::string request_id{};

    Status validate() const {
        if (request_id.empty()) {
            return Status::INVALID_ARGUMENT("request_id is required for delete");
        }
        return Status::OK();
    }
};

struct CasParam {
    const Key& key;
    const Value& expected;
    const Value& value;
    std::string request_id{};

    Status validate() const {
        if (request_id.empty()) {
            return Status::INVALID_ARGUMENT("request_id is required for cas");
        }
        return Status::OK();
    }
};

struct ReplicaRuntimeOptions {
    std::string data_dir;
    int32_t raft_rpc_timeout_ms{K_DEFAULT_RAFT_RPC_TIMEOUT_MS};
    int32_t raft_do_snapshot_limit{K_DEFAULT_RAFT_SNAPSHOT_LOG_LIMIT};

    bool operator==(const ReplicaRuntimeOptions& other) const {
        return data_dir == other.data_dir && raft_rpc_timeout_ms == other.raft_rpc_timeout_ms &&
               raft_do_snapshot_limit == other.raft_do_snapshot_limit;
    }

    DEFINE_OPERATOR_NOT_EQUAL(ReplicaRuntimeOptions)
};

struct ReplicaInitParam {
    ReplicaID replica_id;
    EngineType engine_type;
    Endpoint local_endpoint;
    std::vector<PeerMember> members;
    ReplicaRuntimeOptions runtime;

    bool operator==(const ReplicaInitParam& other) const {
        if (!(replica_id == other.replica_id)) return false;
        if (!(engine_type == other.engine_type)) return false;
        if (!(local_endpoint == other.local_endpoint)) return false;
        if (!(members == other.members)) return false;
        if (!(runtime == other.runtime)) return false;
        return true;
    }

    DEFINE_OPERATOR_NOT_EQUAL(ReplicaInitParam)
};

}  // namespace adviskv::storage
