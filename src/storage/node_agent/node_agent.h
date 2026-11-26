#pragma once

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <grpcpp/channel.h>

#include "common/background_task.h"
#include "common/constants.h"
#include "common/define.h"
#include "common/model/model.h"
#include "common/optional.h"
#include "common/proto/codec.h"
#include "common/status.h"
#include "meta.grpc.pb.h"
#include "storage/replica/replica_manager.h"

namespace adviskv::storage {

struct NodeAgentReplicaOps {
    std::function<std::vector<ReplicaView>()> list_replica_views;
    std::function<Status(const ReplicaInitParam&)> create_replica;
    std::function<Status(const ReplicaID&)> delete_replica;
    std::function<Status(const ReplicaID&, const PeerMember&)> add_member;
    std::function<Status(const ReplicaID&, const ReplicaID&)> remove_member;

    Status validate() const {
        RETURN_IF_INVALID_CONDITION(to<bool>(list_replica_views), "list_replica_views callback is empty")
        RETURN_IF_INVALID_CONDITION(to<bool>(create_replica), "create_replica callback is empty")
        RETURN_IF_INVALID_CONDITION(to<bool>(delete_replica), "delete_replica callback is empty")
        RETURN_IF_INVALID_CONDITION(to<bool>(add_member), "add_member callback is empty")
        RETURN_IF_INVALID_CONDITION(to<bool>(remove_member), "remove_member callback is empty")
        return Status::OK();
    }
};

struct NodeAgentConf {
    NodeID node_id;
    std::string ip;
    int32_t port{-1};
    std::string resource_pool{K_DEFAULT_RESOURCE_POOL};
    std::string dc;

    std::string meta_host;
    int32_t meta_port{-1};

    int32_t heartbeat_interval_ms{K_DEFAULT_NODE_AGENT_HEARTBEAT_INTERVAL_MS};
    int32_t register_interval_ms{K_DEFAULT_NODE_AGENT_REGISTER_INTERVAL_MS};
    int32_t first_sync_retry_ms{K_DEFAULT_NODE_AGENT_FIRST_SYNC_RETRY_MS};
    int32_t rpc_timeout_ms{K_DEFAULT_NODE_AGENT_RPC_TIMEOUT_MS};
    NodeAgentReplicaOps replica_ops;

    Status validate() const {
        RETURN_IF_INVALID_CONDITION(!node_id.empty(), "node_id should not empty")
        RETURN_IF_INVALID_CONDITION(!ip.empty(), "ip should not empty")
        RETURN_IF_INVALID_CONDITION(port > 0, "port should > 0")
        RETURN_IF_INVALID_CONDITION(!resource_pool.empty(), "resource_pool should not empty")
        RETURN_IF_INVALID_CONDITION(!dc.empty(), "dc should not empty")
        RETURN_IF_INVALID_CONDITION(!meta_host.empty(), "meta_host should not empty")
        RETURN_IF_INVALID_CONDITION(meta_port > 0, "meta_port should > 0")
        RETURN_IF_INVALID_CONDITION(heartbeat_interval_ms > 0, "heartbeat_interval_ms should > 0")
        RETURN_IF_INVALID_CONDITION(register_interval_ms > 0, "register_interval_ms should > 0")
        RETURN_IF_INVALID_CONDITION(first_sync_retry_ms > 0, "first_sync_retry_ms should > 0")
        RETURN_IF_INVALID_CONDITION(rpc_timeout_ms > 0, "rpc_timeout_ms should > 0")
        RETURN_IF_INVALID_STATUS(replica_ops.validate())
        return Status::OK();
    }
};

class NodeAgent {
public:
    NodeAgent();
    ~NodeAgent();

    Status init(NodeAgentConf conf);
    Status start();
    Status stop();

private:
    class HeartbeatTask;
    class RegisterTask;

    Status heartbeat_once_();
    Status send_heartbeat_once_(meta_rpc::HeartbeatResponse* response);

    Status register_node_();

    Status apply_expected_replica_(const ExpectedReplica& instruction);
    Optional<ReplicaID> find_local_leader_replica_(const ShardID& shard_id) const;
    ReplicaInitParam make_replica_init_param_(const ExpectedReplica& expects) const;
    meta_rpc::HeartbeatRequest make_heartbeat_request_() const;

    NodeAgentConf conf_;

    std::shared_ptr<grpc::Channel> channel_;
    std::unique_ptr<meta_rpc::MetaService::Stub> stub_;
    std::unique_ptr<HeartbeatTask> heartbeat_task_;
    std::unique_ptr<RegisterTask> register_task_;
    bool initialized_{false};
};

}  // namespace adviskv::storage
