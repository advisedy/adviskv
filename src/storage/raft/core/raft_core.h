#pragma once

#include <cstdint>
#include <utility>
#include <vector>

#include "common/model/model.h"
#include "common/status.h"
#include "common/tick_trigger.h"
#include "storage/model/param.h"
#include "storage/raft/raft_apply.h"
#include "storage/raft/raft_election.h"
#include "storage/raft/raft_log.h"
#include "storage/raft/raft_membership.h"
#include "storage/raft/raft_read_only.h"
#include "storage/raft/raft_replication.h"

namespace adviskv::storage {

// RaftCore 本身不加锁，调用方要保证所有访问串行进行。
class RaftCore {
public:
    RaftCore(const ReplicaID& self_id, const std::vector<PeerMember>& members);

    void tick(RaftEffects& effects);

    // propose
    std::pair<Status, LogIndex> propose(const WriteProposal& proposal, RaftEffects& effects);
    std::vector<std::pair<Status, LogIndex>> propose_batch(const std::vector<WriteProposal>& proposals,
                                                           RaftEffects& effects);

    // 处理别的 replica 发过来的 Raft RPC 请求
    void handle_request_vote(const RequestVoteParam& param, RequestVoteResult& result, RaftEffects& effects);
    void handle_pre_vote(const PreVoteParam& param, PreVoteResult& result, RaftEffects& effects);
    void handle_append_entries(const AppendEntriesParam& param, AppendEntriesResult& result, RaftEffects& effects);

    // 处理自己发出去的 Raft RPC 的 response
    void handle_vote_response(const ReplicaID& from, const RequestVoteResult& result, RaftEffects& effects);
    void handle_pre_vote_response(const ReplicaID& from, const PreVoteResult& result, RaftEffects& effects);
    Status handle_append_response(const ReplicaID& from, const AppendEntriesParam& sent_param,
                                  const AppendEntriesResult& result, RaftEffects& effects);
    void handle_append_send_failed(const ReplicaID& from, const AppendEntriesParam& sent_param, const Status& status);

    // 查询当前 raft 的状态
    const ReplicaID& self_id() const;
    ReplicaRole role() const;
    Term current_term() const;
    LogIndex commit_index() const;
    LogIndex last_applied() const;
    LogIndex last_log_index() const;
    Term last_log_term() const;
    LogIndex snapshot_index() const;
    Term snapshot_term() const;
    int quorum_size() const;
    bool is_leader() const;
    RaftMemberType member_type(const ReplicaID& replica_id) const;
    std::vector<RaftMember> raft_members() const;

    bool is_recovering() const;

    // apply 相关的推进
    const LogEntry* next_committed_entry() const;
    void advance_last_applied(LogIndex applied);
    Status apply_config_entry(const LogEntry& entry);

    // 快照相关
    Status truncate_log(LogIndex index);
    void install_snapshot(const SnapshotHeader& header, RaftEffects& effects);
    std::vector<LogEntry> snapshot_suffix(const SnapshotHeader& header) const;
    Term applied_term() const;

    void handle_install_snapshot_response(const ReplicaID& from, const InstallSnapshotParam& sent_param,
                                          const InstallSnapshotResult& result, RaftEffects& effects);
    void handle_install_snapshot_send_failed(const ReplicaID& from, const InstallSnapshotParam& sent_param,
                                             const Status& status);

    Status prepare_install_snapshot(const InstallSnapshotParam& param, RaftEffects& effects, LogIndex& watermark_out);

    // recovery 的时候会用到的更新
    void update_raft_meta(const RaftMeta& meta);
    void update_log_entries(const std::vector<LogEntry>& entries);
    void update_membership(const std::vector<RaftMember>& members);
    void enter_recovering();

    // 成员变更
    Status ensure_add_learner(const PeerMember& member, RaftEffects& effects);
    Status ensure_remove_member(const ReplicaID& replica_id, RaftEffects& effects);

    Status start_read(uint64_t read_id, RaftEffects& effects);
    void cancel_read(uint64_t read_id);

    ///////////////////////////////////////
    // 测试用的入口
    LogIndex next_index_for_test(const ReplicaID& target) const { return replication_.next_index(target); }

    LogIndex inflight_snapshot_index_for_test(const ReplicaID& target) const {
        return replication_.inflight_snapshot_index(target);
    }
    ///////////////////////////////////////
private:
    friend class RaftCoreTestPeer;

    Status ensure_ready_() const;
    Status ensure_writable_leader_() const;
    Status ensure_readable_leader_() const;
    bool later_than_other_(Term other_term, LogIndex other_index) const;
    Status ensure_vote_preconditions_(const RequestVoteParam& param) const;

    // recent_leader_active
    bool is_recent_leader_active_() const;
    void clear_recent_leader_active_();
    void mark_recent_leader_active_();

    void record_hard_state_(RaftEffects& effects) const;
    const LogEntry* first_unapplied_config_entry_() const;
    bool has_unapplied_config_entry_() const;
    void maybe_promote_ready_learner_(RaftEffects& effects);

    // 角色
    void become_follower_(Term later_term, RaftEffects& effects);
    void become_leader_(RaftEffects& effects);
    void become_candidate_(RaftEffects& effects);
    void become_pre_candidate_(RaftEffects& effects);
    void send_request_vote_to_(const PeerMember& member, RaftEffects& effects);
    void send_pre_vote_to_(const PeerMember& member, RaftEffects& effects);
    void step_down_if_become_non_member_();

    LogIndex append_entry_(LogEntry entry, RaftEffects& effects);
    Status propose_config_entry_(LogEntry entry, RaftEffects& effects);
    void try_update_commit_index_(RaftEffects& effects);
    void broadcast_append_entries_(RaftEffects& effects);

    RaftLog::InstallSnapshotResult install_snapshot_into_log_(const SnapshotHeader& header);

    void finish_recovering_();
    bool has_committed_current_term_entry_() const;

    ReplicaID self_id_;
    RaftElection election_;
    RaftLog raft_log_;
    RaftApply raft_apply_;
    RaftMembership membership_;
    RaftReplication replication_;
    RaftReadOnly read_only_;

    TickTrigger election_tick_trigger_;
    TickTrigger heartbeat_tick_trigger_;

    bool recent_leader_active_{false};
    bool recovering_{false};
};

}  // namespace adviskv::storage
