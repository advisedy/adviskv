#pragma once

#include <cstddef>
#include <unordered_map>

#include "common/model/model.h"
#include "storage/model/model.h"
#include "storage/raft/raft_apply.h"
#include "storage/raft/raft_log.h"
#include "storage/raft/raft_membership.h"

namespace adviskv::storage {

class RaftReplication {
public:
    struct CommitAdvanceResult {
        bool advanced{false};
        LogIndex old_commit_index{0};
        LogIndex new_commit_index{0};
    };

    RaftReplication(const ReplicaID& self_id, const RaftMembership& membership, const RaftLog& raft_log,
                    RaftApply& raft_apply);
    void reset_for_leader();
    void broadcast_append_entries(Term current_term, RaftEffects& effects);

    bool is_stale_append_response(const ReplicaID& replica_id, const AppendEntriesParam& sent_param) const;
    void handle_append_ok(const ReplicaID& replica_id, LogIndex prev_log_index, size_t entries_size);
    void handle_append_failed(const ReplicaID& replica_id, LogIndex follower_last_log_index);
    CommitAdvanceResult try_advance_commit_index(Term current_term);

    void update_snapshot_watermark(const ReplicaID& replica_id, LogIndex snapshot_watermark);
    void clear_snapshot_inflight(const ReplicaID& replica_id, LogIndex snapshot_index);
    LogIndex next_index(const ReplicaID& replica_id) const;
    LogIndex snapshot_watermark(const ReplicaID& replica_id) const;
    LogIndex inflight_snapshot_index(const ReplicaID& replica_id) const;
    bool match_index_at_least(const ReplicaID& replica_id, LogIndex log_index) const;
    void set_next_index_for_test(const ReplicaID& replica_id, LogIndex index);

private:
    struct PeerProgress {
        LogIndex next_index{0};
        LogIndex match_index{0};
        LogIndex snapshot_watermark{0};
        LogIndex inflight_snapshot_index{0};
    };

    const PeerProgress* find_progress_(const ReplicaID& replica_id) const;
    RaftMessageOr build_append_entries_message_(const PeerMember& member, LogIndex next_index, Term current_term);

    ReplicaID self_id_;
    const RaftMembership& membership_;
    const RaftLog& raft_log_;
    RaftApply& raft_apply_;

    std::unordered_map<ReplicaID, PeerProgress, ReplicaIDHash> peers_;
};

}  // namespace adviskv::storage
