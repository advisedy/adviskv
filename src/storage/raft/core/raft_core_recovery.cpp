#include "storage/raft/core/raft_core.h"

namespace adviskv::storage {

void RaftCore::update_raft_meta(const RaftMeta& meta) { election_.update_meta(meta); }

void RaftCore::update_log_entries(const std::vector<LogEntry>& entries) { raft_log_.update_entries(entries); }

void RaftCore::update_membership(const std::vector<RaftMember>& members) { membership_.update_raft_members(members); }

void RaftCore::enter_recovering() {
    recovering_ = true;
    clear_recent_leader_active_();
    read_only_.clear();
    election_.become_follower(election_.current_term());
    election_tick_trigger_.stop();
    heartbeat_tick_trigger_.stop();
}

void RaftCore::finish_recovering_() {
    if (!recovering_) return;

    recovering_ = false;
    election_tick_trigger_.reset();
}

}  // namespace adviskv::storage
