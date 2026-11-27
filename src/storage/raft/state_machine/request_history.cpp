#include "storage/raft/state_machine/request_history.h"

namespace adviskv::storage {

const RequestRecord* RequestHistory::find(const std::string& request_id) const {
    auto it = records_.find(request_id);
    return it == records_.end() ? nullptr : &it->second;
}

void RequestHistory::remember(const RequestRecord& record) { records_.insert_or_assign(record.request_id, record); }

void RequestHistory::clear() { records_.clear(); }

std::vector<RequestRecord> RequestHistory::dump_all() const {
    std::vector<RequestRecord> out;
    out.reserve(records_.size());
    for (const auto& [_, record] : records_) {
        out.push_back(record);
    }
    return out;
}

}  // namespace adviskv::storage
