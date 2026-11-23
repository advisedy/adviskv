#include "storage/raft/raft_read_only.h"

#include <algorithm>
#include <utility>

#include "common/metrics/metrics.h"

namespace adviskv::storage {

bool RaftReadOnly::start_read(uint64_t read_id, LogIndex read_index, Term read_term, std::vector<ReplicaID> voter_ids,
                              const ReplicaID& self_id, std::vector<ConfirmedRead>& confirmed_out) {
    PendingRead pending;
    pending.read_index = read_index;
    pending.read_term = read_term;
    pending.voter_ids = std::move(voter_ids);

    if (std::find(pending.voter_ids.begin(), pending.voter_ids.end(), self_id) != pending.voter_ids.end()) {
        pending.confirmed_voters.insert(self_id);
    }

    size_t quorum = pending.voter_ids.size() / 2 + 1;
    if (!pending.voter_ids.empty() && pending.confirmed_voters.size() >= quorum) {
        confirmed_out.push_back(ConfirmedRead{read_id, read_index});
        return true;
    }

    pending_.insert_or_assign(read_id, std::move(pending));
    return false;
}

void RaftReadOnly::on_ack(uint64_t read_id, const ReplicaID& from, Term response_term,
                          std::vector<ConfirmedRead>& confirmed_out) {
    auto it = pending_.find(read_id);
    if (it == pending_.end()) {
        return;
    }

    PendingRead& pending = it->second;
    if (response_term != pending.read_term) {
        return;
    }
    if (std::find(pending.voter_ids.begin(), pending.voter_ids.end(), from) == pending.voter_ids.end()) {
        return;
    }

    if (pending.confirmed_voters.insert(from).second) {
        ADVISKV_METRICS_COUNTER("storage_replica_read_quorum_vote");
    }

    size_t quorum = pending.voter_ids.size() / 2 + 1;
    if (pending.confirmed_voters.size() >= quorum) {
        confirmed_out.push_back(ConfirmedRead{read_id, pending.read_index});
        pending_.erase(it);
    }
}

void RaftReadOnly::abort_all(std::vector<uint64_t>& aborted_out) {
    aborted_out.reserve(aborted_out.size() + pending_.size());
    for (const auto& [read_id, _] : pending_) {
        aborted_out.push_back(read_id);
    }
    pending_.clear();
}

void RaftReadOnly::clear() { pending_.clear(); }

void RaftReadOnly::cancel(uint64_t read_id) { pending_.erase(read_id); }

size_t RaftReadOnly::pending_count() const { return pending_.size(); }

}  // namespace adviskv::storage
