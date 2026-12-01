#include <optional>
#include <utility>

#include "common/constants.h"
#include "common/define.h"
#include "common/log.h"
#include "common/metrics/metrics.h"
#include "common/model/model.h"
#include "common/status.h"
#include "storage/model/param.h"
#include "storage/raft/core/raft_core.h"

namespace adviskv::storage {

LogIndex RaftCore::append_entry_(LogEntry entry, RaftEffects& effects) {
    LogIndex new_index = raft_log_.append_entry(election_.current_term(), std::move(entry));
    const LogEntry* stored = raft_log_.entry_at(new_index);
    if (stored != nullptr) {
        effects.entries_to_append.push_back(*stored);
    }
    return new_index;
}

Status RaftCore::propose_config_entry_(LogEntry entry, RaftEffects& effects) {
    RETURN_IF_INVALID_STATUS(ensure_writable_leader_())
    append_entry_(std::move(entry), effects);
    broadcast_append_entries_(effects);
    if (election_.is_leader() && membership_.has_quorum(1)) {
        try_update_commit_index_(effects);
    }
    return Status::OK();
}

std::pair<Status, LogIndex> RaftCore::propose(const WriteProposal& proposal, RaftEffects& effects) {
    Status leader_status = ensure_writable_leader_();
    if (leader_status.fail()) return {leader_status, -1};

    if (!is_kv_write_op(proposal.op)) {
        return {Status::INVALID_ARGUMENT("invalid write proposal op"), -1};
    }

    LogIndex new_index = append_entry_(proposal.to_log_entry(), effects);
    broadcast_append_entries_(effects);

    if (election_.is_leader() && membership_.has_quorum(1)) {
        try_update_commit_index_(effects);
    }

    return {Status::OK(), new_index};
}

std::vector<std::pair<Status, LogIndex>> RaftCore::propose_batch(const std::vector<WriteProposal>& proposals,
                                                                 RaftEffects& effects) {
    std::vector<std::pair<Status, LogIndex>> results;
    if (proposals.empty()) {
        return results;
    }

    results.reserve(proposals.size());

    if (Status leader_status = ensure_writable_leader_(); leader_status.fail()) {
        for (size_t i = 0; i < proposals.size(); i++) {
            results.emplace_back(leader_status, -1);
        }
        return results;
    }

    bool append_flag = false;
    for (const WriteProposal& proposal : proposals) {
        if (!is_kv_write_op(proposal.op)) {
            results.emplace_back(Status::INVALID_ARGUMENT("invalid write proposal op"), -1);
            continue;
        }

        LogIndex new_index = append_entry_(proposal.to_log_entry(), effects);
        results.emplace_back(Status::OK(), new_index);
        append_flag = true;
    }

    if (append_flag) {
        broadcast_append_entries_(effects);
        if (election_.is_leader() && membership_.has_quorum(1)) {
            try_update_commit_index_(effects);
        }
    }
    return results;
}

/*
注意，在广播的时候，我们会把每一个follower的 从他们next_idx开始到最新的消息
都发送给他们。 具体是会放到pending_message队列里面。
所以每一次广播之后，我们的pending_message就会更新。
*/
void RaftCore::broadcast_append_entries_(RaftEffects& effects) {
    if (ensure_ready_().fail()) return;
    if (!election_.is_leader()) return;

    replication_.broadcast_append_entries(election_.current_term(), effects);
}

// 这个是leadr发过来，raftnode作为follower/cacdidate做的handle
void RaftCore::handle_append_entries(const AppendEntriesParam& param, AppendEntriesResult& result,
                                     RaftEffects& effects) {
    result = AppendEntriesResult{};
    result.success = false;
    result.term = election_.current_term();
    result.last_log_index = raft_log_.last_log_index();
    LOG_DEBUG(
            "[RaftCore Append] handle_append_entries, replica_id:{}, from:{}, term:{}, current_term:{}, prev_log_index:{}, prev_log_term:{}, entry_count:{}, leader_commit:{}",
            self_id_.to_string(), param.from_replica_id.to_string(), param.term, election_.current_term(),
            param.prev_log_index, param.prev_log_term, param.entries.size(), param.leader_commit);

    if (!membership_.contains(param.from_replica_id)) {
        LOG_WARN(
                "[RaftCore Append] replica:{} reject AppendEntries from non-member "
                "replica:{}, term:{}, current_term:{}",
                self_id_.to_string(), param.from_replica_id.to_string(), param.term, election_.current_term());
        return;
    }

    if (param.term < election_.current_term()) {
        ADVISKV_METRICS_COUNTER("storage_raft_handle_append_entries_stale_term");
        LOG_INFO(
                "[RaftCore Append] handle_append_entries, param.term:{} < "
                "election_.current_term:{}",
                param.term, election_.current_term());
        return;
    }

    if (param.term > election_.current_term() || !election_.is_follower()) {
        // 这里的判断条件是，只要role不是FOLLOWER，就会become，但是如果term和param的term是相等的
        // 然后prev_log_index不一样呢？ 这个时候不需要比较一下index吗？
        // 这里并不需要，毕竟append 不需要去干关于选举方面的事情，
        become_follower_(param.term, effects);
    }

    result.term = election_.current_term();
    election_tick_trigger_.clear();
    mark_recent_leader_active_();
    LOG_DEBUG(
            "[RaftCore Append] handle_append_entries: clear election_tick_trigger, "
            "cur_cnt:{}, limit_cnt:{}",
            election_tick_trigger_.get_cur_cnt(), election_tick_trigger_.get_limit_cnt());

    if (param.prev_log_index > 0) {
        if (param.prev_log_index < raft_log_.snapshot_index()) {
            ADVISKV_METRICS_COUNTER("storage_raft_handle_append_entries_prev_behind_snapshot");
            LOG_INFO(
                    "[RaftCore Append] handle_append_entries, replica_id:{} "
                    "reject append entries: param.prev_log_index:{} < snapshot_index_:{}",
                    self_id_.to_string(), param.prev_log_index, raft_log_.snapshot_index());
            return;
        } else if (raft_log_.term_at(param.prev_log_index) != param.prev_log_term) {
            ADVISKV_METRICS_COUNTER("storage_raft_handle_append_entries_prev_mismatch");
            return;
        }
    }
    // if (param.prev_log_index < snapshot_index_) {
    //     //
    //     压测情况下leader那边高并发发送，follower来不及回复，prev_log_index没更新，follower这边接收到的消息过多导致自己跑了快照，就会触发这种情况
    //     ADVISKV_METRICS_COUNTER(
    //         "storage_raft_handle_append_entries_prev_behind_snapshot");
    //     LOG_WARN(
    //         "raft node: follower receive append entries: "
    //         "param.prev_log_index < snapshot_index_!!");
    //     return;
    // }

    if (param.entries.empty()) {
        LOG_DEBUG(
                "[RaftCore Append] handle_append_entries: this is heartbeat, from "
                "replica_id:{}, term:{}, prev_log_index:{}, prev_log_term:{}, "
                "leader_commit:{}",
                param.from_replica_id.to_string(), param.term, param.prev_log_index, param.prev_log_term,
                param.leader_commit);
    } else {
        RaftLog::AppendEntriesResult append_result;
        {
            ADVISKV_METRICS_TIMER("storage_raft_handle_append_entries_log");
            Status append_status = raft_log_.append_entries_from_leader(param.entries, append_result);
            if (append_status.fail()) {
                LOG_WARN(
                        "[RaftCore Append] storage raft handle append entries failed, "
                        "msg={}",
                        append_status.msg());
                return;
            }
            if (append_result.entries_to_rewrite.has_value()) {
                effects.entries_to_rewrite = std::move(append_result.entries_to_rewrite.value());
            } else {
                effects.entries_to_append = std::move(append_result.entries_to_append);
            }
        }
        LOG_DEBUG(
                "[RaftCore Append] handle_append_entries: effects finish, "
                "effect:{}",
                effects.to_string());
    }

    // 不管是否有entry，也就是不管是日志追加还是心跳，都会需要更新commit_idx
    {
        ADVISKV_METRICS_TIMER("storage_raft_handle_append_entries_commit");
        raft_apply_.advance_commit_index_from_leader(param.leader_commit);
    }
    finish_recovering_();

    result.success = true;
    result.term = election_.current_term();
    ADVISKV_METRICS_COUNTER("storage_raft_handle_append_entries_success");
}

Status RaftCore::handle_append_response(const ReplicaID& from, const AppendEntriesParam& sent_param,
                                        const AppendEntriesResult& result, RaftEffects& effects) {
    RETURN_IF_INVALID_STATUS(ensure_ready_())

    if (result.term > election_.current_term()) {
        ADVISKV_METRICS_COUNTER("storage_raft_handle_append_response_higher_term");
        become_follower_(result.term, effects);
        return Status::NOT_LEADER("higher term");
    }

    if (sent_param.read_id != K_INVALID_READ_ID) {
        if (sent_param.term != election_.current_term() || !election_.is_leader()) {
            return Status::OK();
        }
        read_only_.on_ack(sent_param.read_id, from, result.term, effects.confirmed_reads);
        return Status::OK();
    }

    if (sent_param.term != election_.current_term()) {
        LOG_DEBUG(
                "[RaftCore Append] leader replica:{} handle append response: "
                "result.term:{} != "
                "current_term:{}",
                self_id_.to_string(), sent_param.term, election_.current_term());
        return Status::OK();
    }

    if (!election_.is_leader()) {
        ADVISKV_METRICS_COUNTER("storage_raft_handle_append_response_not_leader");
        return Status::NOT_LEADER();
    }

    if (result.success) {
        if (replication_.is_stale_append_response(from, sent_param)) {
            LOG_DEBUG(
                    "[RaftCore Append] leader replica:{} ignore stale success response, from:{}, "
                    "sent prev:{} + 1 != next:{}",
                    self_id_.to_string(), from.to_string(), sent_param.prev_log_index,
                    replication_.next_index(from));
            return Status::OK();
        }
        ADVISKV_METRICS_COUNTER("storage_raft_handle_append_response_success");
        LOG_DEBUG(
                "[RaftCore Append] leader replica:{} append enrties to replica:{} "
                "success.",
                self_id_.to_string(), from.to_string());
        replication_.handle_append_ok(from, sent_param.prev_log_index, sent_param.entries.size());
        try_update_commit_index_(effects);
        maybe_promote_ready_learner_(effects);
    } else {
        ADVISKV_METRICS_COUNTER("storage_raft_handle_append_response_reject");
        // prev_log 对不上

        // 需要先确认一下关于response的时效性
        if (replication_.is_stale_append_response(from, sent_param)) {
            // 说明其实过期了，这个是旧的请求的回应，应该忽略才对
            LOG_DEBUG(
                    "[RaftCore Append] leader replica:{} sent "
                    "param.prev_log_index:{} + 1 != "
                    "next_index_[from]:{}",
                    self_id_.to_string(), sent_param.prev_log_index, replication_.next_index(from));
            return Status::OK();
        }

        replication_.handle_append_failed(from, result.last_log_index);

        LOG_DEBUG(
                "[RaftCore Append] leader replica:{} append enrties to replica:{} "
                "failed. set "
                "next_index:{}",
                self_id_.to_string(), from.to_string(), replication_.next_index(from));
    }
    return Status::OK();
}

void RaftCore::handle_append_send_failed(const ReplicaID& from, const AppendEntriesParam& param, const Status& status) {
    if (ensure_ready_().fail()) return;
    if (!election_.is_leader()) return;
    UNUSED(param);

    ADVISKV_METRICS_COUNTER("storage_raft_append_entries_send_failed");
    LOG_WARN(
            "[RaftCore Append] leader replica:{} append entries send to "
            "replica:{} failed, status:{}",
            self_id_.to_string(), from.to_string(), status.to_string());
}

// raftnode 作为leader，需要更新自己的commit_idx
// 当收到了follower们关于日志复制的回应时，就调用一下这个函数，去更新自己的commit_idx
void RaftCore::try_update_commit_index_(RaftEffects& effects) {
    if (ensure_ready_().fail()) return;

    RaftReplication::CommitAdvanceResult result = replication_.try_advance_commit_index(election_.current_term());
    if (result.advanced) {
        bool committed_remove_member = false;
        for (LogIndex index = result.old_commit_index + 1; index <= result.new_commit_index; ++index) {
            const LogEntry* entry = raft_log_.entry_at(index);
            if (entry != nullptr && entry->op_type == WriteOpType::REMOVE_MEMBER) {
                committed_remove_member = true;
                break;
            }
        }
        if (committed_remove_member) {
            // 这里这样可以保证 quorum
            // 的及时更新，如果是删除follower的话到还好，但是如果是删除leader的话就得有这个，不然quorum没有及时更新，影响正确性，最直观的例子比如是2个节点的情况
            broadcast_append_entries_(effects);
        }
        ADVISKV_METRICS_COUNTER("storage_raft_commit_index_advance");
        ADVISKV_METRICS_COUNTER("storage_raft_committed_entry",
                                static_cast<int64_t>(result.new_commit_index - result.old_commit_index));
    }
}

const LogEntry* RaftCore::first_unapplied_config_entry_() const {
    for (LogIndex index = raft_apply_.last_applied() + 1; index <= raft_log_.last_log_index(); ++index) {
        const LogEntry* entry = raft_log_.entry_at(index);
        if (entry != nullptr && is_config_change_op(entry->op_type)) {
            return entry;
        }
    }
    return nullptr;
}

bool RaftCore::has_unapplied_config_entry_() const { return first_unapplied_config_entry_() != nullptr; }

Status RaftCore::ensure_add_learner(const PeerMember& member, RaftEffects& effects) {
    RETURN_IF_INVALID_STATUS(ensure_writable_leader_())
    if (membership_.contains(member.replica_id)) {
        return Status::OK();
    }
    const LogEntry* pending_entry = first_unapplied_config_entry_();
    if (pending_entry != nullptr) {
        if (pending_entry->config_member == member && pending_entry->op_type == WriteOpType::ADD_LEARNER) {
            return Status::OK();
        }

        return Status::RETRY_ERROR("another config change is in progress");
    }
    LogEntry entry;
    entry.op_type = WriteOpType::ADD_LEARNER;
    entry.config_member = member;
    return propose_config_entry_(std::move(entry), effects);
}

Status RaftCore::ensure_remove_member(const ReplicaID& replica_id, RaftEffects& effects) {
    RETURN_IF_INVALID_STATUS(ensure_writable_leader_())
    if (!membership_.contains(replica_id)) {
        return Status::OK();
    }
    const LogEntry* pending_entry = first_unapplied_config_entry_();
    if (pending_entry != nullptr) {
        if (pending_entry->config_replica_id == replica_id && pending_entry->op_type == WriteOpType::REMOVE_MEMBER) {
            return Status::OK();
        }
        return Status::RETRY_ERROR("another config change is in progress");
    }
    LogEntry entry;
    entry.op_type = WriteOpType::REMOVE_MEMBER;
    entry.config_replica_id = replica_id;
    return propose_config_entry_(std::move(entry), effects);
}

void RaftCore::maybe_promote_ready_learner_(RaftEffects& effects) {
    if (ensure_writable_leader_().fail()) return;
    if (has_unapplied_config_entry_()) return;

    LogIndex target_index = raft_log_.last_log_index();
    for (const PeerMember& learner : membership_.learners()) {
        if (!replication_.match_index_at_least(learner.replica_id, target_index)) {
            continue;
        }
        LogEntry entry;
        entry.op_type = WriteOpType::PROMOTE_VOTER;
        entry.config_replica_id = learner.replica_id;
        UNUSED(propose_config_entry_(std::move(entry), effects));
        return;
    }
}

}  // namespace adviskv::storage
