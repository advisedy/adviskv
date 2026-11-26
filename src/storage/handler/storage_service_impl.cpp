#include "storage/handler/storage_service_impl.h"

#include <optional>
#include <string_view>
#include <utility>

#include <fmt/format.h>
#include <grpcpp/server_context.h>
#include <grpcpp/support/status.h>

#include "common/confmgr.h"
#include "common/constants.h"
#include "common/defer.h"
#include "common/define.h"
#include "common/log.h"
#include "common/metrics/metrics.h"
#include "common/model/model.h"
#include "common/status.h"
#include "storage.pb.h"
#include "storage/model/param.h"
#include "storage/proto/codec.h"
#include "storage/replica/replica_manager.h"

namespace adviskv::storage {
namespace {

void record_storage_write_handler_result(std::string_view op_name, const Status& status) {
    const std::string prefix = fmt::format("storage_{}_handler", op_name);
    if (status.ok()) {
        ADVISKV_METRICS_COUNTER(prefix + "_success");
        return;
    }
    ADVISKV_METRICS_COUNTER(prefix + "_failure");
    switch (status.code()) {
        case StatusCode::NOT_LEADER:
            ADVISKV_METRICS_COUNTER(prefix + "_not_leader");
            break;
        case StatusCode::IS_FAULTED:
            ADVISKV_METRICS_COUNTER(prefix + "_faulted");
            break;
        case StatusCode::NOT_YET_COMMIT:
            ADVISKV_METRICS_COUNTER(prefix + "_not_yet_commit");
            break;
        case StatusCode::REPLICA_NOT_FOUND:
            ADVISKV_METRICS_COUNTER(prefix + "_replica_not_found");
            break;
        case StatusCode::REPLICA_MANAGER_NOT_FOUND:
            ADVISKV_METRICS_COUNTER(prefix + "_replica_manager_not_found");
            break;
        default:
            ADVISKV_METRICS_COUNTER(prefix + "_other_error");
            break;
    }
}

Status check_test_api_enabled() {
    if (CONF_GET_BOOL("enable_test_api", K_DEFAULT_STORAGE_TEST_API_ENABLED)) {
        return Status::OK();
    }
    return Status::ERROR("enable_test_api is false");
}

Optional<ReplicaID> resolve_replica(const ReplicaManager* replica_manager, const pb::ReplicaID& replica_id_pb,
                                    Status& out_status) {
    if (replica_manager == nullptr) {
        out_status = Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"};
        return std::nullopt;
    }
    ReplicaID replica_id;
    if (!codec::decode(replica_id_pb, replica_id)) {
        out_status = Status::INVALID_ARGUMENT("replica_id is not valid");
        return std::nullopt;
    }
    return replica_id;
}

}  // namespace

grpc::Status StorageServiceImpl::Put(grpc::ServerContext* context, const rpc::PutRequest* request,
                                     rpc::PutResponse* response) {
    ADVISKV_METRICS_TIMER("storage_put_handler");
    ADVISKV_METRICS_COUNTER("storage_put_handler_request");

    UNUSED(context);
    Status status = Status::OK();
    auto record_result = Defer([&status]() { record_storage_write_handler_result("put", status); });

    auto resolved = resolve_replica(replica_manager_.get(), request->replica_id(), status);
    if (!resolved) {
        LOG_WARN("replica put failed, code = {}, msg = {}", to<int>(status.code()), status.msg());
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }
    const ReplicaID replica_id = *resolved;

    PutParam param{request->key(), request->value(), request->request_id()};
    status = replica_manager_->put(replica_id, param);

    if (!status.ok()) {
        LOG_WARN(
                "replica put failed, table_id = {}, shard_id = {}, key = {}, value "
                "= {}, msg = {}",
                replica_id.table_id, replica_id.shard_index, request->key(), request->value(), status.msg());
    }

    codec::status_to_base_rsp(response, status);
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::Cas(grpc::ServerContext* context, const rpc::CasRequest* request,
                                     rpc::CasResponse* response) {
    ADVISKV_METRICS_TIMER("storage_cas_handler");
    ADVISKV_METRICS_COUNTER("storage_cas_handler_request");

    UNUSED(context);
    Status status = Status::OK();
    auto record_result = Defer([&status]() { record_storage_write_handler_result("cas", status); });

    auto resolved = resolve_replica(replica_manager_.get(), request->replica_id(), status);
    if (!resolved) {
        LOG_WARN("replica cas failed, code = {}, msg = {}", to<int>(status.code()), status.msg());
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }
    const ReplicaID replica_id = *resolved;

    CasParam param{request->key(), request->expected(), request->value(), request->request_id()};
    status = replica_manager_->cas(replica_id, param);

    if (!status.ok()) {
        LOG_WARN(
                "replica cas failed, table_id = {}, shard_id = {}, key = {}, expected = {}, value "
                "= {}, msg = {}",
                replica_id.table_id, replica_id.shard_index, request->key(), request->expected(), request->value(),
                status.msg());
    }

    codec::status_to_base_rsp(response, status);
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::Get(grpc::ServerContext* context, const rpc::GetRequest* request,
                                     rpc::GetResponse* response) {
    UNUSED(context);

    Status status;
    auto resolved = resolve_replica(replica_manager_.get(), request->replica_id(), status);
    if (!resolved) {
        LOG_WARN("replica get failed, code = {}, msg = {}", to<int>(status.code()), status.msg());
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }
    const ReplicaID replica_id = *resolved;

    GetParam param{request->key()};
    Value value;

    status = replica_manager_->get(replica_id, param, value);

    if (!status.ok()) {
        LOG_WARN(
                "replica get failed, table_id = {}, shard_id = {}, key = {}, msg = "
                "{}",
                replica_id.table_id, replica_id.shard_index, request->key(), status.msg());
    }
    codec::status_to_base_rsp(response, status);
    if (status.fail()) {
        return grpc::Status::OK;
    }
    response->set_value(value);

    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::Delete(grpc::ServerContext* context, const rpc::DeleteRequest* request,
                                        rpc::DeleteResponse* response) {
    ADVISKV_METRICS_TIMER("storage_delete_handler");
    ADVISKV_METRICS_COUNTER("storage_delete_handler_request");

    UNUSED(context);
    Status status = Status::OK();
    auto record_result = Defer([&status]() { record_storage_write_handler_result("delete", status); });

    auto resolved = resolve_replica(replica_manager_.get(), request->replica_id(), status);
    if (!resolved) {
        LOG_WARN("replica delete failed, code = {}, msg = {}", to<int>(status.code()), status.msg());
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }
    const ReplicaID replica_id = *resolved;

    status = replica_manager_->del(replica_id, DelParam{request->key(), request->request_id()});

    if (!status.ok()) {
        LOG_WARN(
                "replica delete failed, table_id = {}, shard_id = {}, key = {}, "
                "msg = {}",
                replica_id.table_id, replica_id.shard_index, request->key(), status.msg());
    }

    codec::status_to_base_rsp(response, status);
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::CreateReplica(grpc::ServerContext* context, const rpc::CreateReplicaRequest* request,
                                               rpc::CreateReplicaResponse* response) {
    UNUSED(context);

    if (Status status = check_test_api_enabled(); status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    if (!replica_manager_) {
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }

    ReplicaInitParam param;
    if (!codec::decode(request->replica_id(), param.replica_id)) {
        codec::status_to_base_rsp(response, Status::INVALID_ARGUMENT("replica_id is not valid"));
        return grpc::Status::OK;
    }
    if (!is_valid_enum_value<EngineType>(request->engine_type())) {
        codec::status_to_base_rsp(response, Status{StatusCode::INVALID_ARGUMENT, "engine_type is not valid"});
        return grpc::Status::OK;
    }
    param.engine_type = static_cast<EngineType>(request->engine_type());
    param.members.clear();
    for (const auto& member : request->initial_members()) {
        PeerMember peer_member;
        if (!codec::decode(member, peer_member)) {
            codec::status_to_base_rsp(response, Status::INVALID_ARGUMENT("peer member is not valid"));
            return grpc::Status::OK;
        }
        param.members.push_back(std::move(peer_member));
    }
    param.local_endpoint = Endpoint{CONF_GET_STR("ip"), CONF_GET_INT("port")};

    Status status = replica_manager_->add_replica(param);
    codec::status_to_base_rsp(response, status);
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::DeleteReplica(grpc::ServerContext* context, const rpc::DeleteReplicaRequest* request,
                                               rpc::DeleteReplicaResponse* response) {
    UNUSED(context);

    if (Status status = check_test_api_enabled(); status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    if (!replica_manager_) {
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }

    ReplicaID replica_id;
    if (!codec::decode(request->replica_id(), replica_id)) {
        codec::status_to_base_rsp(response, Status::INVALID_ARGUMENT("replica_id is not valid"));
        return grpc::Status::OK;
    }
    Status status = replica_manager_->delete_replica(replica_id);
    codec::status_to_base_rsp(response, status);
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::GetReplicaInfo(grpc::ServerContext* context, const rpc::GetReplicaInfoRequest* request,
                                                rpc::GetReplicaInfoResponse* response) {
    UNUSED(context);

    if (Status status = check_test_api_enabled(); status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    if (!replica_manager_) {
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }

    ReplicaID replica_id;
    if (!codec::decode(request->replica_id(), replica_id)) {
        codec::status_to_base_rsp(response, Status::INVALID_ARGUMENT("replica_id is not valid"));
        return grpc::Status::OK;
    }
    auto replica = replica_manager_->get_replica_view(replica_id);
    if (!replica) {
        response->set_exists(false);
        codec::status_to_base_rsp(response, Status::OK());
        return grpc::Status::OK;
    }

    response->set_exists(true);
    auto* info = response->mutable_replica();
    codec::encode(replica->replica_id, *info->mutable_replica_id());
    info->set_role(static_cast<int32_t>(replica->role));
    info->set_status(static_cast<int32_t>(replica->status));
    info->set_term(replica->current_term);
    codec::encode(Endpoint{CONF_GET_STR("ip"), CONF_GET_INT("port")}, *info->mutable_endpoint());
    codec::status_to_base_rsp(response, Status::OK());
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::RequestVote(grpc::ServerContext* context, const rpc::RequestVoteRequest* request,
                                             rpc::RequestVoteResponse* response) {
    UNUSED(context);
    if (!replica_manager_) {
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }
    RequestVoteParam param;
    Status status = codec::decode(*request, param);
    if (status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    LOG_DEBUG("[StorageService] RequestVote request, from:{}, to:{}, term:{}, last_log_index:{}, last_log_term:{}",
              param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term, param.last_log_index,
              param.last_log_term);

    RequestVoteResult result;
    status = replica_manager_->handle_request_vote(param.to_replica_id, param, result);

    codec::status_to_base_rsp(response, status);
    if (status.ok()) codec::encode(result, *response);
    LOG_DEBUG(
            "[StorageService] RequestVote response, from:{}, to:{}, request_term:{}, response_term:{}, "
            "vote_granted:{}, status:{}",
            param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term, result.term,
            result.vote_granted, status.to_string());

    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::PreVote(grpc::ServerContext* context, const rpc::PreVoteRequest* request,
                                         rpc::PreVoteResponse* response) {
    UNUSED(context);
    if (!replica_manager_) {
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }
    PreVoteParam param;
    Status status = codec::decode(*request, param);
    if (status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    LOG_DEBUG("[StorageService] PreVote request, from:{}, to:{}, term:{}, last_log_index:{}, last_log_term:{}",
              param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term, param.last_log_index,
              param.last_log_term);

    PreVoteResult result;
    status = replica_manager_->handle_pre_vote(param.to_replica_id, param, result);

    codec::status_to_base_rsp(response, status);
    if (status.ok()) codec::encode(result, *response);
    LOG_DEBUG(
            "[StorageService] PreVote response, from:{}, to:{}, request_term:{}, response_term:{}, "
            "vote_granted:{}, status:{}",
            param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.term, result.term,
            result.vote_granted, status.to_string());

    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::AppendEntries(grpc::ServerContext* context, const rpc::AppendEntriesRequest* request,
                                               rpc::AppendEntriesResponse* response) {
    ADVISKV_METRICS_TIMER("storage_raft_append_entries_handler");
    ADVISKV_METRICS_COUNTER("storage_raft_append_entries_handler_request");

    UNUSED(context);

    if (!replica_manager_) {
        ADVISKV_METRICS_COUNTER("storage_raft_append_entries_handler_replica_manager_not_found");
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }
    AppendEntriesParam param;
    Status status = codec::decode(*request, param);
    if (status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    AppendEntriesResult result;
    status = replica_manager_->handle_append_entries(param.to_replica_id, param, result);
    codec::status_to_base_rsp(response, status);
    codec::encode(result, *response);
    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::InstallSnapshot(grpc::ServerContext* context,
                                                 const rpc::InstallSnapshotRequest* request,
                                                 rpc::InstallSnapshotResponse* response) {
    UNUSED(context);

    if (!replica_manager_) {
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }

    InstallSnapshotParam param;
    Status status = codec::decode(*request, param);
    if (status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    InstallSnapshotResult result;
    status = replica_manager_->handle_install_snapshot(param.to_replica_id, param, result);

    result.status = status;
    codec::encode(result, *response);
    if (status.fail()) {
        LOG_WARN("replica handle install snapshot failed, status:{}", status.to_string());
    }

    return grpc::Status::OK;
}

grpc::Status StorageServiceImpl::TestGetReplicaState(grpc::ServerContext* context,
                                                     const rpc::TestGetReplicaStateRequest* request,
                                                     rpc::TestGetReplicaStateResponse* response) {
    if (Status status = check_test_api_enabled(); status.fail()) {
        codec::status_to_base_rsp(response, status);
        return grpc::Status::OK;
    }

    UNUSED(context);

    if (!replica_manager_) {
        LOG_WARN("replica manager is nullptr");
        codec::status_to_base_rsp(response, Status{StatusCode::REPLICA_MANAGER_NOT_FOUND, "replica manager not found"});
        return grpc::Status::OK;
    }

    ShardID shard_id{
            request->table_id(),
            request->shard_index(),
    };
    auto replica = replica_manager_->get_replica_view_by_shard(shard_id);
    if (!replica) {
        response->set_exists(false);
        codec::status_to_base_rsp(response, Status::ERROR("replica not found"));
        return grpc::Status::OK;
    }

    const ReplicaView& res = *replica;
    codec::status_to_base_rsp(response, Status::OK());
    response->set_exists(true);
    response->set_role(static_cast<int32_t>(replica->role));
    response->set_status(static_cast<int32_t>(replica->status));
    response->set_current_term(res.current_term);
    response->set_commit_index(res.commit_index);
    response->set_last_applied(res.last_applied);
    response->set_snapshot_index(res.snapshot_index);
    response->set_snapshot_term(res.snapshot_term);
    return grpc::Status::OK;
}

}  // namespace adviskv::storage
