#include "storage/raft/core/raft_core.h"

#include <utility>
#include <vector>

namespace adviskv::storage {

bool RaftCore::has_committed_current_term_entry_() const {
    return raft_apply_.has_committed_current_term_entry(election_.current_term());
}

Status RaftCore::start_read(uint64_t read_id, RaftEffects& effects) {
    RETURN_IF_INVALID_STATUS(ensure_readable_leader_())

    const Term read_term = election_.current_term();
    const LogIndex read_index = raft_apply_.commit_index();

    std::vector<ReplicaID> voter_ids;
    for (const RaftMember& member : membership_.raft_members()) {
        if (is_raft_voter(member.member_type)) {
            voter_ids.push_back(member.peer.replica_id);
        }
    }

    if (read_only_.start_read(read_id, read_index, read_term, std::move(voter_ids), self_id_,
                              effects.confirmed_reads)) {
        return Status::OK();
    }

    const LogIndex prev_log_index = raft_log_.last_log_index();
    const Term prev_log_term = raft_log_.last_log_term();
    for (const RaftMember& member : membership_.raft_members()) {
        if (!is_raft_voter(member.member_type)) continue;
        if (member.peer.replica_id == self_id_) continue;

        AppendEntriesParam param;
        param.from_replica_id = self_id_;
        param.to_replica_id = member.peer.replica_id;
        param.term = read_term;
        param.prev_log_index = prev_log_index;
        param.prev_log_term = prev_log_term;
        param.leader_commit = read_index;
        param.read_id = read_id;

        RaftMessage msg;
        msg.type = RaftMessageType::APPEND_ENTRIES;
        msg.target = member.peer;
        msg.append_param = std::move(param);
        effects.messages.push_back(std::move(msg));
    }
    return Status::OK();
}

void RaftCore::cancel_read(uint64_t read_id) { read_only_.cancel(read_id); }

}  // namespace adviskv::storage
