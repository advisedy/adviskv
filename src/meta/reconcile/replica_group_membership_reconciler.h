#pragma once

#include <vector>

#include "common/model/model.h"
#include "common/status.h"
#include "meta/model/model.h"
#include "meta/reconcile/replica_group_reconcile_util.h"

namespace adviskv::meta {

class MetaStore;
class NodeSelector;
class ReplicaGroupReconciler;

class ReplicaGroupMembershipReconciler {
private:
    friend class ReplicaGroupReconciler;

    ReplicaGroupMembershipReconciler(MetaStore* store, NodeSelector* selector);

    Status run_();
    Status reconcile_group_(const ReplicaGroup& group);
    Status add_members_(const ReplicaGroup& group, int32_t count_to_add);
    Status remove_members_(const ReplicaGroup& group, int32_t count_to_remove);
    Status remove_specific_members_(const ReplicaGroup& group, const std::vector<ReplicaID>& victims);
    Status cleanup_group_(const ReplicaGroup& group);

    MetaStore* store_{nullptr};
    NodeSelector* selector_{nullptr};
};

}  // namespace adviskv::meta
