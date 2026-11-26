#pragma once

#include <vector>

#include "common/model/model.h"
#include "common/status.h"

namespace adviskv::storage {

class KVEngine {
public:
    KVEngine() = default;
    virtual ~KVEngine() = default;

    virtual Status put(const Key& key, const Value& value) = 0;
    virtual Status get(const Key& key, Value& value) = 0;
    virtual Status del(const Key& key) = 0;
    virtual Status clear() = 0;
    virtual std::vector<KV> dump_all() const = 0;
};
}  // namespace adviskv::storage
