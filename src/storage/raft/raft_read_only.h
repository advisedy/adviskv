#pragma once

#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/model/model.h"
#include "storage/model/model.h"

namespace adviskv::storage {

class RaftReadOnly {
public:
    bool start_read(uint64_t read_id, LogIndex read_index, Term read_term, std::vector<ReplicaID> voter_ids,
                    const ReplicaID& self_id, std::vector<ConfirmedRead>& confirmed_out);

    void on_ack(uint64_t read_id, const ReplicaID& from, Term response_term,
                std::vector<ConfirmedRead>& confirmed_out);

    void abort_all(std::vector<uint64_t>& aborted_out);
    void clear();
    void cancel(uint64_t read_id);
    size_t pending_count() const;

private:
    struct PendingRead {
        LogIndex read_index{0};
        Term read_term{0};
        std::vector<ReplicaID> voter_ids;
        std::unordered_set<ReplicaID, ReplicaIDHash> confirmed_voters;
    };

    std::unordered_map<uint64_t, PendingRead> pending_;
};

}  // namespace adviskv::storage
