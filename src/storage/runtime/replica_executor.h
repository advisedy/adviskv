#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <vector>

#include "common/constants.h"
#include "common/define.h"
#include "common/status.h"
#include "common/thread_pool.h"
#include "storage/model/param.h"

namespace adviskv::storage {

class ReplicaExecutor {
public:
    using TaskFunc = std::function<void()>;
    using CancelFunc = std::function<void(const Status&)>;
    using WriteBatchHandler = std::function<void(std::vector<WriteRequest>)>;

    ReplicaExecutor(ThreadPool& pool, WriteBatchHandler write_batch_handler,
                    size_t max_write_batch = K_REPLICA_MAX_PROPOSAL_BATCH_SIZE);
    ~ReplicaExecutor();

    DISALLOW_COPY_AND_ASSIGN(ReplicaExecutor)

    void start();
    bool post_task(TaskFunc run, CancelFunc on_cancel = {});
    bool post_write(WriteRequest request);

    void close(const Status& status);
    void close_and_wait(const Status& status);

    bool active() const;
    bool closed() const;
    Status close_status() const;

private:
    struct PendingTask {
        TaskFunc run;
        CancelFunc on_cancel;
    };

    void drain_();
    void schedule_drain_();
    void cancel_batch_(std::deque<PendingTask>& tasks, size_t start_index, std::vector<WriteRequest>& writes,
                      const Status& status);

    ThreadPool& pool_;
    WriteBatchHandler write_batch_handler_;
    size_t max_write_batch_{K_REPLICA_MAX_PROPOSAL_BATCH_SIZE};

    mutable std::mutex mutex_;
    std::condition_variable idle_cv_;
    bool active_{false};
    bool closed_{false};
    bool running_{false};
    Status close_status_{Status::ERROR("replica executor is stopped")};
    std::deque<PendingTask> pending_tasks_;
    std::vector<WriteRequest> pending_writes_;
};

}  // namespace adviskv::storage
