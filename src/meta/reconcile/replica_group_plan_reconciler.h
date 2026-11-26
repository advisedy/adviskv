#pragma once

#include "common/model/model.h"
#include "common/status.h"
#include "meta/model/model.h"
#include "meta/reconcile/replica_group_reconcile_util.h"

namespace adviskv::meta {

class MetaStore;
class NodeSelector;
class ReplicaGroupReconciler;

class ReplicaGroupPlanReconciler {
private:
    friend class ReplicaGroupReconciler;

    explicit ReplicaGroupPlanReconciler(MetaStore* store);

    Status run_();
    Status reconcile_table_(const Table& table);
    Status reconcile_present_table_(const Table& table);
    Status ensure_group_for_shard_(const Table& table, ShardIndex shard_index);
    Status reconcile_absent_table_(const Table& table);

    MetaStore* store_{nullptr};
};

}  // namespace adviskv::meta
