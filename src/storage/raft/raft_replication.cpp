#include "storage/raft/raft_replication.h"

#include <algorithm>
#include <optional>
#include <utility>

#include "common/constants.h"
#include "common/log.h"
#include "storage/model/model.h"
#include "storage/raft/raft_log.h"

namespace adviskv::storage {

RaftReplication::RaftReplication(const ReplicaID& self_id, const RaftMembership& membership, const RaftLog& raft_log,
                                 RaftApply& raft_apply)
        : self_id_(self_id), membership_(membership), raft_log_(raft_log), raft_apply_(raft_apply) {
    for (const PeerMember& member : membership_.peer_members()) {
        if (member.replica_id == self_id_) continue;
        peers_.emplace(member.replica_id, PeerProgress{});
    }
}

const RaftReplication::PeerProgress* RaftReplication::find_progress_(const ReplicaID& replica_id) const {
    auto it = peers_.find(replica_id);
    return it != peers_.end() ? &it->second : nullptr;
}

void RaftReplication::reset_for_leader() {
    peers_.clear();
    const LogIndex initial_next = raft_log_.last_log_index() + 1;
    for (const PeerMember& member : membership_.peer_members()) {
        if (member.replica_id == self_id_) continue;
        PeerProgress progress;
        progress.next_index = initial_next;
        peers_.emplace(member.replica_id, progress);
    }
}

void RaftReplication::broadcast_append_entries(Term current_term, RaftEffects& effects) {
    for (const RaftMember& member : membership_.raft_members()) {
        if (member.peer.replica_id == self_id_) continue;

        PeerProgress& progress = peers_[member.peer.replica_id];
        if (progress.next_index == 0) {
            progress.next_index = raft_log_.last_log_index() + 1;
        }

        RaftMessageOr msg = build_append_entries_message_(member.peer, progress.next_index, current_term);
        if (msg.has_value()) {
            effects.messages.push_back(std::move(*msg));
        }
    }
}

bool RaftReplication::is_stale_append_response(const ReplicaID& replica_id,
                                               const AppendEntriesParam& sent_param) const {
    return sent_param.prev_log_index + 1 != next_index(replica_id);
}

void RaftReplication::handle_append_ok(const ReplicaID& replica_id, LogIndex prev_log_index, size_t entries_size) {
    PeerProgress& progress = peers_[replica_id];
    const LogIndex matched_index = prev_log_index + static_cast<LogIndex>(entries_size);
    if (matched_index > progress.match_index) {
        progress.match_index = matched_index;
    }
    progress.next_index = progress.match_index + 1;
}

void RaftReplication::handle_append_failed(const ReplicaID& replica_id, LogIndex follower_last_log_index) {
    PeerProgress& progress = peers_[replica_id];
    LogIndex new_next = std::min(follower_last_log_index, raft_log_.last_log_index()) + 1;

    if (new_next >= progress.next_index && progress.next_index > 1) {
        new_next = progress.next_index - 1;
    }

    progress.next_index = std::max(new_next, progress.match_index + 1);
}

RaftReplication::CommitAdvanceResult RaftReplication::try_advance_commit_index(Term current_term) {
    CommitAdvanceResult result;
    result.old_commit_index = raft_apply_.commit_index();
    result.new_commit_index = result.old_commit_index;

    for (LogIndex idx = raft_apply_.commit_index() + 1; idx <= raft_log_.last_log_index(); ++idx) {
        if (raft_log_.term_at(idx) != current_term) {
            continue;
        }

        int success_cnt = 1;
        for (const auto& member : membership_.voters()) {
            if (member.replica_id == self_id_) {
                continue;
            }
            if (match_index_at_least(member.replica_id, idx)) {
                success_cnt++;
            }
        }

        if (membership_.has_quorum(success_cnt)) {
            LOG_DEBUG("replica:{} commit_index pushed success. from {} to {}.", self_id_.to_string(),
                      raft_apply_.commit_index(), idx);
            raft_apply_.set_commit_index(idx);
        }
    }

    result.new_commit_index = raft_apply_.commit_index();
    result.advanced = result.new_commit_index > result.old_commit_index;
    return result;
}

void RaftReplication::update_snapshot_watermark(const ReplicaID& replica_id, LogIndex snapshot_watermark) {
    PeerProgress& progress = peers_[replica_id];
    const LogIndex old_watermark = progress.snapshot_watermark;
    const LogIndex old_match = progress.match_index;
    const LogIndex old_next = progress.next_index;

    progress.snapshot_watermark = std::max(progress.snapshot_watermark, snapshot_watermark);
    progress.match_index = std::max(progress.match_index, snapshot_watermark);
    progress.next_index = std::max(progress.next_index, snapshot_watermark + 1);

    LOG_DEBUG(
            "[Raft Replication] update snapshot watermark, replica_id:{}, "
            "snapshot_watermark:[old:{}, new:{}], match_index:[old:{}, new:{}], next_index:[old:{}, new:{}]",
            replica_id.to_string(), old_watermark, progress.snapshot_watermark, old_match, progress.match_index,
            old_next, progress.next_index);
}

void RaftReplication::clear_snapshot_inflight(const ReplicaID& replica_id, LogIndex snapshot_index) {
    auto it = peers_.find(replica_id);
    if (it != peers_.end() && it->second.inflight_snapshot_index == snapshot_index) {
        it->second.inflight_snapshot_index = 0;
    }
}

LogIndex RaftReplication::next_index(const ReplicaID& replica_id) const {
    const PeerProgress* progress = find_progress_(replica_id);
    return progress != nullptr ? progress->next_index : 0;
}

LogIndex RaftReplication::snapshot_watermark(const ReplicaID& replica_id) const {
    const PeerProgress* progress = find_progress_(replica_id);
    return progress != nullptr ? progress->snapshot_watermark : 0;
}

LogIndex RaftReplication::inflight_snapshot_index(const ReplicaID& replica_id) const {
    const PeerProgress* progress = find_progress_(replica_id);
    return progress != nullptr ? progress->inflight_snapshot_index : 0;
}

bool RaftReplication::match_index_at_least(const ReplicaID& replica_id, LogIndex log_index) const {
    const PeerProgress* progress = find_progress_(replica_id);
    return (progress != nullptr ? progress->match_index : 0) >= log_index;
}

void RaftReplication::set_next_index_for_test(const ReplicaID& replica_id, LogIndex index) {
    peers_[replica_id].next_index = index;
}

RaftMessageOr RaftReplication::build_append_entries_message_(const PeerMember& member, LogIndex next_index,
                                                            Term current_term) {
    LogIndex prev_log_index = next_index - 1;

    if (prev_log_index < raft_log_.snapshot_index()) {
        const LogIndex snapshot_index = raft_log_.snapshot_index();
        PeerProgress& progress = peers_[member.replica_id];
        if (progress.inflight_snapshot_index > 0) {
            LOG_DEBUG(
                    "[Raft Replication] replica:{} skip install snapshot to replica:{}, inflight_snapshot_index:{}",
                    self_id_.to_string(), member.replica_id.to_string(), progress.inflight_snapshot_index);
            return std::nullopt;
        }
        progress.inflight_snapshot_index = snapshot_index;

        LOG_INFO("[Raft Replication] replica:{} build message, install snapshot to replica:{}, snapshot_index:{}",
                 self_id_.to_string(), member.replica_id.to_string(), snapshot_index);
        RaftMessage msg;
        msg.type = RaftMessageType::INSTALL_SNAPSHOT;
        msg.target = member;
        msg.snapshot_param.from_replica_id = self_id_;
        msg.snapshot_param.to_replica_id = member.replica_id;
        msg.snapshot_param.term = current_term;
        msg.snapshot_param.snapshot_index = snapshot_index;
        msg.snapshot_param.snapshot_term = raft_log_.snapshot_term();
        return msg;
    }

    AppendEntriesParam param;
    param.from_replica_id = self_id_;
    param.to_replica_id = member.replica_id;
    param.term = current_term;
    param.prev_log_index = prev_log_index;
    param.prev_log_term = raft_log_.term_at(prev_log_index);
    param.leader_commit = raft_apply_.commit_index();
    param.entries = raft_log_.entries_from(next_index, K_RAFT_MAX_APPEND_ENTRIES_PER_MESSAGE);

    LOG_DEBUG(
            "[Raft Replication] replica:{} build message, append entries to "
            "replica:{}, pre_log_index:{}, prev_log_term:{}, last_log_index:{}, "
            "current_term:{}",
            param.from_replica_id.to_string(), param.to_replica_id.to_string(), param.prev_log_index,
            param.prev_log_term, raft_log_.last_log_index(), raft_log_.last_log_term());

    RaftMessage msg;
    msg.type = RaftMessageType::APPEND_ENTRIES;
    msg.target = member;
    msg.append_param = std::move(param);
    return msg;
}

}  // namespace adviskv::storage
