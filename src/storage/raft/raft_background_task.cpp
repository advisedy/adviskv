#include "storage/raft/raft_background_task.h"

#include "storage/replica/replica.h"
#include "storage/replica/replica_manager.h"

namespace adviskv::storage {

RaftTickTask::RaftTickTask(ReplicaManager* manager) : BackgroundTask(), manager_(manager) {}

void RaftTickTask::run() {
    manager_->tick();
}

}  // namespace adviskv::storage