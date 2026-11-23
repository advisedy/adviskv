#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "common/constants.h"
#include "common/define.h"
#include "common/thread_pool.h"
#include "storage/raft/iraft_rpc_transport.h"
#include "storage/runtime/raft_transport.h"

namespace adviskv::storage {

struct StorageEnvOptions {
    size_t replica_worker_count{K_STORAGE_REPLICA_WORKER_COUNT};
    size_t snapshot_io_worker_count{K_STORAGE_SNAPSHOT_IO_WORKER_COUNT};
    size_t raft_rpc_worker_count{K_STORAGE_RAFT_RPC_WORKER_COUNT};
    int32_t raft_rpc_timeout_ms{K_DEFAULT_RAFT_RPC_TIMEOUT_MS};
};

class StorageEnv {
public:
    explicit StorageEnv(const StorageEnvOptions& options = {});
    StorageEnv(const StorageEnvOptions& options, std::unique_ptr<IRaftRpcTransport> rpc_transport);
    ~StorageEnv();

    DISALLOW_COPY_AND_ASSIGN(StorageEnv)

    void stop();

    ThreadPool& replica_pool() { return replica_pool_; }
    ThreadPool& snapshot_io_pool() { return snapshot_io_pool_; }
    RaftTransport& raft_transport() { return raft_transport_; }

private:
    ThreadPool replica_pool_;
    ThreadPool snapshot_io_pool_;
    RaftTransport raft_transport_;
};

}  // namespace adviskv::storage
