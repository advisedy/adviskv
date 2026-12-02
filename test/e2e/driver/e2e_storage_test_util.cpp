#include "e2e_storage_test_util.h"

#include <fmt/core.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <chrono>
#include <thread>

#include "common/define.h"
#include "common/proto/codec.h"
#include "e2e_assert.h"
#include "e2e_route_util.h"
#include "storage.grpc.pb.h"

namespace adviskv::e2e {

using Clock = std::chrono::steady_clock;

bool get_replica_state_for_test(const Endpoint& endpoint, TableID table_id,
                                ShardIndex shard_index, const Options& options,
                                ReplicaState* state, std::string* error) {
    if (state == nullptr) {
        *error = "state is nullptr";
        return false;
    }

    const std::string target = endpoint.to_string();

    auto channel =
        grpc::CreateChannel(target, grpc::InsecureChannelCredentials());
    auto stub = rpc::StorageService::NewStub(channel);

    rpc::TestGetReplicaStateRequest request;
    request.set_table_id(table_id);
    request.set_shard_index(shard_index);

    rpc::TestGetReplicaStateResponse response;
    grpc::ClientContext client_context;
    client_context.set_deadline(std::chrono::system_clock::now() +
                                std::chrono::milliseconds(options.timeout_ms));
    const grpc::Status status =
        stub->TestGetReplicaState(&client_context, request, &response);
    if (!grpc_ok(status, "TestGetReplicaState", error)) {
        return false;
    }
    if (!base_rsp_ok(response.base_rsp().code(), response.base_rsp().msg(),
                     "TestGetReplicaState", error)) {
        return false;
    }

    state->exists = response.exists();
    if (state->exists && !codec::decode(response.replica_id(), state->replica_id)) {
        *error = "replica id in TestGetReplicaState response is not valid";
        return false;
    }
    if (!is_valid_enum_value<ReplicaRole>(response.role())) {
        *error = "replica role is not valid";
        return false;
    }
    state->role = static_cast<ReplicaRole>(response.role());
    if (!is_valid_enum_value<StorageReplicaStatus>(response.status())) {
        *error = "replica storage status is not valid";
        return false;
    }
    state->status = static_cast<StorageReplicaStatus>(response.status());
    state->current_term = response.current_term();
    state->commit_index = response.commit_index();
    state->last_applied = response.last_applied();
    state->snapshot_index = response.snapshot_index();
    state->snapshot_term = response.snapshot_term();
    return true;
}

bool get_route_replica_states_for_test(E2EContext* context, const Key& key,
                                       RouteReplicaStatesForTest* states,
                                       std::string* error) {
    if (states == nullptr) {
        *error = "states is nullptr";
        return false;
    }

    states->followers.clear();
    if (!get_route(context, key, &states->route, error)) {
        return false;
    }

    bool leader_found = false;
    for (const RouteReplica& replica : states->route.replicas) {
        if (replica.role == ReplicaRole::LEADER) {
            states->leader = replica;
            leader_found = true;
        } else {
            states->followers.push_back(replica);
        }
    }

    if (!leader_found) {
        *error = "leader not found";
        return false;
    }

    if (!get_replica_state_for_test(states->leader.endpoint,
                                    states->route.shard_id.table_id,
                                    states->route.shard_id.shard_index, context->options(),
                                    &states->leader_state, error)) {
        return false;
    }
    if (!states->leader_state.exists) {
        *error = "leader replica not found on its node";
        return false;
    }
    return true;
}

bool wait_replica_apply_index_at_least_for_test(
    const Endpoint& endpoint, TableID table_id, ShardIndex shard_index,
    int64_t target_apply_index, const Options& options,
    std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    std::string last_error = "not attempted";
    ReplicaState last_state;
    while (Clock::now() < deadline) {
        std::string error;
        if (get_replica_state_for_test(endpoint, table_id, shard_index, options,
                                       &last_state, &error) &&
            last_state.exists &&
            last_state.last_applied >= target_apply_index) {
            print_pass(
                "wait replica apply index",
                fmt::format("{}:{} shard_index={} last_applied={} target={}",
                            endpoint.ip, endpoint.port, shard_index,
                            last_state.last_applied, target_apply_index));
            return true;
        }
        last_error =
            error.empty()
                ? fmt::format("exists={}, last_applied={}, target={}",
                              last_state.exists, last_state.last_applied,
                              target_apply_index)
                : error;
        std::this_thread::sleep_for(
            std::chrono::milliseconds(options.poll_interval_ms));
    }

    print_fail("wait replica apply index",
               fmt::format("{}:{} shard_index={} timed out: {}", endpoint.ip,
                           endpoint.port, shard_index, last_error));
    return false;
}

bool wait_replica_snapshot_index_at_least_for_test(
    const Endpoint& endpoint, TableID table_id, ShardIndex shard_index,
    int64_t target_snapshot_index, const Options& options,
    std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    std::string last_error = "not attempted";
    ReplicaState last_state;
    while (Clock::now() < deadline) {
        std::string error;
        if (get_replica_state_for_test(endpoint, table_id, shard_index, options,
                                       &last_state, &error) &&
            last_state.exists &&
            last_state.snapshot_index >= target_snapshot_index) {
            print_pass(
                "wait replica snapshot index",
                fmt::format("{}:{} shard_index={} snapshot_index={} target={}",
                            endpoint.ip, endpoint.port, shard_index,
                            last_state.snapshot_index, target_snapshot_index));
            return true;
        }
        last_error =
            error.empty()
                ? fmt::format("exists={}, snapshot_index={}, target={}",
                              last_state.exists, last_state.snapshot_index,
                              target_snapshot_index)
                : error;
        std::this_thread::sleep_for(
            std::chrono::milliseconds(options.poll_interval_ms));
    }

    print_fail("wait replica snapshot index",
               fmt::format("{}:{} shard_index={} timed out: {}", endpoint.ip,
                           endpoint.port, shard_index, last_error));
    return false;
}

}  // namespace adviskv::e2e
