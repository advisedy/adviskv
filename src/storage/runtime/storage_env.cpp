#include "storage/runtime/storage_env.h"

namespace adviskv::storage {

StorageEnv::StorageEnv(const StorageEnvOptions& options) : raft_transport_(options.raft_rpc_timeout_ms) {
    replica_pool_.start(options.replica_worker_count);
    snapshot_io_pool_.start(options.snapshot_io_worker_count);
    raft_transport_.start(options.raft_rpc_worker_count);
}

StorageEnv::~StorageEnv() { stop(); }

void StorageEnv::stop() {
    raft_transport_.stop();
    snapshot_io_pool_.stop();
    replica_pool_.stop();
}

}  // namespace adviskv::storage
