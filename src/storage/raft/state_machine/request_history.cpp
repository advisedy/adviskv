#include "storage/raft/state_machine/request_history.h"

#include <utility>

namespace adviskv::storage {

Status RequestHistory::find(const std::string& request_id, RequestRecord& record) const {
    if (request_id.empty()) {
        return Status::INVALID_ARGUMENT("request_id is empty");
    }
    auto it = records_.find(request_id);
    if (it == records_.end()) {
        return Status::KEY_NOT_FOUND("request_id not found");
    }
    record = it->second;
    return Status::OK();
}

bool RequestHistory::insert(RequestRecord record) {
    if (record.request_id.empty()) {
        return false;
    }
    std::string id = record.request_id;
    return records_.emplace(std::move(id), std::move(record)).second;
}

void RequestHistory::upsert(RequestRecord record) {
    if (record.request_id.empty()) {
        return;
    }
    std::string id = record.request_id;
    records_[std::move(id)] = std::move(record);
}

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
