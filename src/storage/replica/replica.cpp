#include "storage/replica/replica.h"

#include <algorithm>
#include <utility>

#include "common/constants.h"
#include "common/define.h"
#include "common/log.h"
#include "common/metrics/metrics.h"

namespace adviskv::storage {

Replica::Replica(const ReplicaInitParam& param)
        : replica_id_(param.replica_id),
          raft_core_(param.replica_id, param.members),
          store_(param.runtime.data_dir, param.replica_id),
          state_machine_(param.engine_type),
          snapshot_log_limit_(param.runtime.raft_do_snapshot_limit) {}

Status Replica::open() {
    Status status = store_.init();
    if (status.fail()) {
        faulted_ = true;
        return status;
    }
    ReplicaStore::RecoverResult recovered;
    status = store_.recover(recovered);
    if (status.fail()) {
        faulted_ = true;
        return status;
    }
    if (recovered.snapshot) {
        status = state_machine_.restore(*recovered.snapshot);
        if (status.fail()) {
            faulted_ = true;
            return status;
        }
        RaftEffects unused;
        raft_core_.install_snapshot(recovered.snapshot->header, unused);
    }
    raft_core_.update_raft_meta(recovered.raft_meta);
    raft_core_.update_log_entries(recovered.wal_entries);
    if (recovered.need_recover) raft_core_.enter_recovering();
    return Status::OK();
}

void Replica::reply_(ReplicaOutput& output, WriteCallback target, const Status& status) {
    if (target) output.replies.emplace_back(WriteReply{std::move(target), status});
}

void Replica::reply_(ReplicaOutput& output, ReadCallback target, const Status& status, Value value) {
    if (target) output.replies.emplace_back(ReadReply{std::move(target), status, std::move(value)});
}

ReplicaOutput Replica::finish_output_(ReplicaOutput output) const {
    output.summary = summary();
    return output;
}

ReplicaOutput Replica::submit_writes(std::vector<WriteRequest> requests) {
    ReplicaOutput output;
    if (faulted_) {
        for (auto& request : requests)
            reply_(output, std::move(request.callback), Status::IS_FAULTED("replica is faulted"));
        return finish_output_(std::move(output));
    }
    std::vector<WriteProposal> proposals;
    std::vector<WriteCallback> targets;
    proposals.reserve(requests.size());
    targets.reserve(requests.size());
    for (auto& request : requests) {
        const auto& proposal = request.proposal;
        if (!is_kv_write_op(proposal.op) || proposal.request_id.empty()) {
            reply_(output, std::move(request.callback), Status::INVALID_ARGUMENT("invalid write or missing request_id"));
            continue;
        }
        if (raft_core_.is_leader()) {
            ADVISKV_METRICS_COUNTER("storage_replica_request_record_check_request");
            const RequestRecord* record;
            {
                ADVISKV_METRICS_TIMER("storage_replica_request_record_check");
                ADVISKV_METRICS_TIMER("storage_replica_request_record_lookup");
                record = state_machine_.find_request(proposal.request_id);
            }
            if (record) {
                ADVISKV_METRICS_COUNTER("storage_replica_request_record_hit");
                reply_(output, std::move(request.callback),
                       record->retry_status(RequestRecord::request_payload_hash(proposal)));
                continue;
            }
            ADVISKV_METRICS_COUNTER("storage_replica_request_record_miss");
        }
        proposals.push_back(std::move(request.proposal));
        targets.push_back(std::move(request.callback));
    }
    if (proposals.empty()) return finish_output_(std::move(output));
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        const auto results = raft_core_.propose_batch(proposals, effects);
        if (results.size() != targets.size()) {
            const Status error = Status::ERROR("proposal batch result size mismatch");
            for (auto& target : targets)
                reply_(output, std::move(target), error);
            enter_fault_(output, error);
            return error;
        }
        for (size_t i = 0; i < results.size(); ++i) {
            if (results[i].first.fail())
                reply_(output, std::move(targets[i]), results[i].first);
            else
                pending_.track_write(results[i].second, std::move(targets[i]));
        }
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutputWith<ReadID> Replica::submit_read(const Key& key, ReadCallback target) {
    ReplicaOutput output;
    if (faulted_) {
        reply_(output, std::move(target), Status::IS_FAULTED("replica is faulted"));
        return {K_INVALID_READ_ID, finish_output_(std::move(output))};
    }
    const ReadID id = pending_.allocate_read_id();
    pending_.track_read(id, key, std::move(target));
    Status status = step_(output, [&](RaftEffects& effects) { return raft_core_.start_read(id, effects); });
    if (status.fail()) {
        reply_(output, pending_.take_read(id), faulted_ ? Status::IS_FAULTED("replica is faulted") : status);
        return {K_INVALID_READ_ID, finish_output_(std::move(output))};
    }
    return {id, finish_output_(std::move(output))};
}

ReplicaOutput Replica::cancel_read(ReadID id, const Status& status) {
    ReplicaOutput output;
    if (id != K_INVALID_READ_ID) {
        raft_core_.cancel_read(id);
        reply_(output, pending_.take_read(id), status);
    }
    return finish_output_(std::move(output));
}

ReplicaOutputWith<Status> Replica::handle_request_vote(const RequestVoteParam& param, RequestVoteResult& result) {
    result = {};
    ReplicaOutput output;
    Status status = step_(output, [&](RaftEffects& effects) {
        raft_core_.handle_request_vote(param, result, effects);
        return Status::OK();
    });
    if (status.fail()) {
        result.vote_granted = false;
        result.term = raft_core_.current_term();
    }
    return {status, finish_output_(std::move(output))};
}

ReplicaOutputWith<Status> Replica::handle_pre_vote(const PreVoteParam& param, PreVoteResult& result) {
    result = {};
    ReplicaOutput output;
    Status status = step_(output, [&](RaftEffects& effects) {
        raft_core_.handle_pre_vote(param, result, effects);
        return Status::OK();
    });
    if (status.fail()) {
        result.vote_granted = false;
        result.term = raft_core_.current_term();
    }
    return {status, finish_output_(std::move(output))};
}

ReplicaOutputWith<Status> Replica::handle_append_entries(const AppendEntriesParam& param, AppendEntriesResult& result) {
    result = {};
    ReplicaOutput output;
    Status status = step_(output, [&](RaftEffects& effects) {
        raft_core_.handle_append_entries(param, result, effects);
        return Status::OK();
    });
    if (status.fail()) {
        result.success = false;
        result.term = raft_core_.current_term();
    }
    return {status, finish_output_(std::move(output))};
}

ReplicaOutputWith<Status> Replica::handle_install_snapshot(const InstallSnapshotParam& param,
                                                           InstallSnapshotResult& result) {
    result = {};
    ReplicaOutput output;
    LogIndex watermark = 0;
    Status status = step_(
            output,
            [&](RaftEffects& effects) { return raft_core_.prepare_install_snapshot(param, effects, watermark); },
            [&]() -> Status {
                if (watermark >= param.snapshot_index) {
                    recv_session_.reset();
                    result.snapshot_watermark = watermark;
                    return Status::OK();
                }
                RETURN_IF_INVALID_STATUS(recv_session_.validate_or_begin(param))
                Status status = store_.append_snapshot_chunk(param);
                if (status.fail()) {
                    enter_fault_(output, status);
                    return status;
                }
                recv_session_.advance(param.data.size());
                if (param.done) {
                    SnapshotHeader header{param.snapshot_index, param.snapshot_term, {}};
                    SnapshotData snapshot;
                    status = store_.publish_received_snapshot(param, raft_core_.snapshot_suffix(header), snapshot);
                    recv_session_.reset();
                    if (status.fail()) {
                        enter_fault_(output, status);
                        return status;
                    }
                    status = state_machine_.restore(snapshot);
                    if (status.fail()) {
                        enter_fault_(output, status);
                        return status;
                    }
                    RaftEffects unused;
                    raft_core_.install_snapshot(snapshot.header, unused);
                }
                result.snapshot_watermark = std::max(param.snapshot_index, raft_core_.snapshot_index());
                return Status::OK();
            });
    result.term = raft_core_.current_term();
    result.status = status;
    if (status.fail()) result.snapshot_watermark = 0;
    return {status, finish_output_(std::move(output))};
}

ReplicaOutputWith<Status> Replica::add_member(const PeerMember& member) {
    ReplicaOutput output;
    Status status = step_(output, [&](RaftEffects& effects) { return raft_core_.ensure_add_learner(member, effects); });
    return {status, finish_output_(std::move(output))};
}

ReplicaOutputWith<Status> Replica::remove_member(const ReplicaID& id) {
    ReplicaOutput output;
    Status status = step_(output, [&](RaftEffects& effects) { return raft_core_.ensure_remove_member(id, effects); });
    return {status, finish_output_(std::move(output))};
}

ReplicaOutput Replica::on_tick() {
    ReplicaOutput output;
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        raft_core_.tick(effects);
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_vote_response(const ReplicaID& from, const RequestVoteResult& result) {
    ReplicaOutput output;
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        raft_core_.handle_vote_response(from, result, effects);
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_pre_vote_response(const ReplicaID& from, const PreVoteResult& result) {
    ReplicaOutput output;
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        raft_core_.handle_pre_vote_response(from, result, effects);
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_append_response(const ReplicaID& from, const AppendEntriesParam& sent,
                                          const AppendEntriesResult& result) {
    ReplicaOutput output;
    IGNORE_RESULT(step_(
            output, [&](RaftEffects& effects) { return raft_core_.handle_append_response(from, sent, result, effects); }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_append_send_failed(const ReplicaID& from, const AppendEntriesParam& sent,
                                             const Status& status) {
    ReplicaOutput output;
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        UNUSED(effects);
        raft_core_.handle_append_send_failed(from, sent, status);
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_snapshot_response(const ReplicaID& from, const InstallSnapshotParam& sent,
                                            const InstallSnapshotResult& result) {
    ReplicaOutput output;
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        raft_core_.handle_install_snapshot_response(from, sent, result, effects);
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_snapshot_send_failed(const ReplicaID& from, const InstallSnapshotParam& sent,
                                               const Status& status) {
    ReplicaOutput output;
    IGNORE_RESULT(step_(output, [&](RaftEffects& effects) {
        UNUSED(effects);
        raft_core_.handle_install_snapshot_send_failed(from, sent, status);
        return Status::OK();
    }))
    return finish_output_(std::move(output));
}

ReplicaOutput Replica::on_local_snapshot_done(LogIndex index, Term term, const Status& status) {
    ReplicaOutput output;
    local_snapshot_inflight_ = false;
    if (faulted_) return finish_output_(std::move(output));
    if (status.fail()) {
        enter_fault_(output, status);
        return finish_output_(std::move(output));
    }
    IGNORE_RESULT(step_(output, [&](RaftEffects&) {
        SnapshotHeader header{index, term, {}};
        bool published = false;
        Status saved = store_.publish_local_snapshot(index, raft_core_.snapshot_suffix(header), published);
        if (published) {
            RaftEffects unused;
            raft_core_.install_snapshot(header, unused);
        }
        if (saved.fail()) enter_fault_(output, saved);
        return saved;
    }))
    return finish_output_(std::move(output));
}

void Replica::drain_pending_(ReplicaOutput& output, const Status& status) {
    for (auto& target : pending_.take_all_writes())
        reply_(output, std::move(target), status);
    for (auto& target : pending_.take_all_reads())
        reply_(output, std::move(target), status);
}

ReplicaOutput Replica::fail_all_pending(const Status& status) {
    ReplicaOutput output;
    drain_pending_(output, status);
    return finish_output_(std::move(output));
}

Status Replica::step_(ReplicaOutput& output, const std::function<Status(RaftEffects&)>& action,
                     const std::function<Status()>& after_persist) {
    if (faulted_) return Status::IS_FAULTED("replica is faulted");
    ADVISKV_METRICS_TIMER("storage_replica_raft_loop_step");
    RaftEffects effects;
    Status status = action(effects);
    if (faulted_) return status;
    Status saved = store_.save(effects);
    if (saved.fail()) {
        enter_fault_(output, saved);
        return saved;
    }
    for (auto& target : pending_.take_unconfirmed_reads(effects.aborted_reads))
        reply_(output, std::move(target), Status::NOT_LEADER("leader or term changed during read"));
    pending_.confirm_reads(effects.confirmed_reads);
    if (status.ok() && after_persist) status = after_persist();
    if (faulted_) return status;
    if (status.ok()) prepare_messages_(output, std::move(effects.messages));
    RETURN_IF_INVALID_STATUS(apply_committed_entries_(output))
    if (!raft_core_.is_leader()) drain_pending_(output, Status::NOT_LEADER("leader changed before request completed"));
    RETURN_IF_INVALID_STATUS(execute_ready_reads_and_build_replies_(output))
    maybe_prepare_local_snapshot_(output);
    return faulted_ ? Status::IS_FAULTED("replica is faulted") : status;
}

void Replica::prepare_messages_(ReplicaOutput& output, std::vector<RaftMessage> messages) {
    for (auto& message : messages) {
        OutboundRaftMessage outbound;
        if (message.type == RaftMessageType::INSTALL_SNAPSHOT) {
            Status status = store_.open_snapshot_reader(message.snapshot_param.snapshot_index,
                                                        message.snapshot_param.snapshot_term, outbound.snapshot);
            if (status.fail()) {
                raft_core_.handle_install_snapshot_send_failed(message.target.replica_id, message.snapshot_param,
                                                               status);
                continue;
            }
        }
        outbound.message = std::move(message);
        output.messages.push_back(std::move(outbound));
    }
}

Status Replica::apply_committed_entries_(ReplicaOutput& output) {
    if (raft_core_.last_applied() >= raft_core_.commit_index()) {
        return Status::OK();
    }

    ADVISKV_METRICS_TIMER("storage_replica_apply_committed_entries");
    ADVISKV_METRICS_COUNTER("storage_replica_apply_committed_entries_request");

    while (raft_core_.last_applied() < raft_core_.commit_index()) {
        const LogEntry* entry = raft_core_.next_committed_entry();
        if (entry == nullptr) {
            Status err = Status::ERROR("missing committed log entry");
            enter_fault_(output, err);
            return err;
        }
        ADVISKV_METRICS_COUNTER("storage_replica_apply_entry");
        Status status = apply_one_entry_(output, *entry);
        if (status.fail()) {
            enter_fault_(output, status);
            return status;
        }
    }

    return Status::OK();
}

Status Replica::apply_one_entry_(ReplicaOutput& output, const LogEntry& entry) {
    Status op_status = Status::OK();
    if (is_config_change_op(entry.op_type)) {
        RETURN_IF_INVALID_STATUS(raft_core_.apply_config_entry(entry))
    } else {
        ApplyResult result = state_machine_.apply(entry);
        RETURN_IF_INVALID_STATUS(result.status)
        op_status = result.op_status;
    }
    raft_core_.advance_last_applied(entry.index);
    reply_(output, pending_.take_write(entry.index), op_status);
    return Status::OK();
}

Status Replica::execute_ready_reads_and_build_replies_(ReplicaOutput& output) {
    if (pending_.pending_read_count() == 0) {
        return Status::OK();
    }

    std::vector<PendingRequests::ReadyRead> ready = pending_.take_ready_reads(raft_core_.last_applied());
    for (size_t i = 0; i < ready.size(); ++i) {
        auto& item = ready[i];
        Value value;
        Status status = state_machine_.get(item.key, value);
        reply_(output, std::move(item.callback), status, std::move(value));
        if (status.fail() && status.code() != StatusCode::KEY_NOT_FOUND) {
            for (++i; i < ready.size(); ++i)
                reply_(output, std::move(ready[i].callback), Status::IS_FAULTED("replica is faulted"));
            enter_fault_(output, status);
            return status;
        }
        ADVISKV_METRICS_COUNTER("storage_replica_read_completed");
    }
    return Status::OK();
}

void Replica::maybe_prepare_local_snapshot_(ReplicaOutput& output) {
    if (faulted_ || local_snapshot_inflight_ || snapshot_log_limit_ <= 0) return;
    if (raft_core_.last_applied() - raft_core_.snapshot_index() < snapshot_log_limit_) return;
    auto snapshot = std::make_shared<SnapshotData>();
    Status status = state_machine_.capture_snapshot(*snapshot);
    if (status.fail()) {
        enter_fault_(output, status);
        return;
    }
    snapshot->header = SnapshotHeader{raft_core_.last_applied(), raft_core_.applied_term(), raft_core_.raft_members()};
    local_snapshot_inflight_ = true;
    output.snapshot = SnapshotWriteTask{snapshot->header.apply_index, snapshot->header.apply_term,
                                        [this, snapshot]() { return store_.write_snapshot_candidate(*snapshot); }};
}

void Replica::enter_fault_(ReplicaOutput& output, const Status& status) {
    if (faulted_) return;
    faulted_ = true;
    LOG_WARN("[Replica] enter faulted, replica_id:{}, status:{}", replica_id_.to_string(), status.to_string());
    drain_pending_(output, Status::IS_FAULTED("replica is faulted"));
    output.messages.clear();
    output.snapshot.reset();
}

ReplicaSummary Replica::summary() const {
    ReplicaSummary current;
    current.role = raft_core_.role();
    current.current_term = raft_core_.current_term();
    current.snapshot_index = raft_core_.snapshot_index();
    current.snapshot_term = raft_core_.snapshot_term();
    current.commit_index = raft_core_.commit_index();
    current.last_applied = raft_core_.last_applied();
    current.is_recovering = raft_core_.is_recovering();
    current.faulted = faulted_;
    current.members = raft_core_.raft_members();
    return current;
}

}  // namespace adviskv::storage
