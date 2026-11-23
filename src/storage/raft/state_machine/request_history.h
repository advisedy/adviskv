#pragma once

#include <cstddef>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "storage/model/model.h"

namespace adviskv::storage {

class RequestHistory {
public:
    Status find(const std::string& request_id, RequestRecord& record) const;
    bool insert(RequestRecord record);
    void upsert(RequestRecord record);
    void clear();
    std::vector<RequestRecord> dump_all() const;
    size_t size() const { return records_.size(); }

private:
    std::unordered_map<std::string, RequestRecord> records_;
};

}  // namespace adviskv::storage
