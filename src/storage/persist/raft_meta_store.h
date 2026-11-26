#pragma once

#include <string>

#include "common/status.h"
#include "storage/model/model.h"

namespace adviskv::storage {


class RaftMetaStore {
public:
    explicit RaftMetaStore(std::string raft_meta_path);

    Status save(const RaftMeta& meta);
    Status load(RaftMeta& meta) const;

private:
    std::string raft_meta_path_;
};

}  // namespace adviskv::storage