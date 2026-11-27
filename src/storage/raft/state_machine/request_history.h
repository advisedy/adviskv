#pragma once

#include <string>
#include <unordered_map>
#include <vector>

#include "storage/model/model.h"

namespace adviskv::storage {

class RequestHistory {
public:
    const RequestRecord* find(const std::string& request_id) const;
    void remember(const RequestRecord& record);
    void clear();
    std::vector<RequestRecord> dump_all() const;

private:
    std::unordered_map<std::string, RequestRecord> records_;
};

}  // namespace adviskv::storage
