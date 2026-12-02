#pragma once

#include "common/model/model.h"
#include "common/status.h"
#include "meta/model/model.h"

namespace adviskv::meta {

class MetaStore;
class RouteService;

class RouteReconciler {
private:
    friend class RouteService;

    explicit RouteReconciler(MetaStore* store);

    Status run_();
    Status check_shard_route_(const Table& table, ShardSeq shard_seq);

    MetaStore* store_{nullptr};
};

}  // namespace adviskv::meta
