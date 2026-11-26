#include "storage/runtime/replica_executor.h"

#include <algorithm>
#include <utility>

namespace adviskv::storage {

ReplicaExecutor::ReplicaExecutor(ThreadPool& pool, WriteBatchHandler write_batch_handler, size_t max_write_batch)
        : pool_(pool),
          write_batch_handler_(std::move(write_batch_handler)),
          max_write_batch_(max_write_batch > 0 ? max_write_batch : 1) {}

ReplicaExecutor::~ReplicaExecutor() { close_and_wait(Status::ERROR("replica executor is stopped")); }

void ReplicaExecutor::start() {
    std::lock_guard lock(mutex_);
    if (closed_) {
        return;
    }
    active_ = true;
}

bool ReplicaExecutor::post_task(TaskFunc run, CancelFunc on_cancel) {
    if (!run) {
        return false;
    }
    bool need_schedule = false;
    {
        std::lock_guard lock(mutex_);
        if (!active_ || closed_) {
            return false;
        }
        pending_tasks_.push_back(PendingTask{std::move(run), std::move(on_cancel)});
        if (!running_) {
            running_ = true;
            need_schedule = true;
        }
    }
    if (need_schedule) {
        schedule_drain_();
    }
    return true;
}

bool ReplicaExecutor::post_write(WriteRequest request) {
    bool need_schedule = false;
    {
        std::lock_guard lock(mutex_);
        if (!active_ || closed_) {
            return false;
        }
        pending_writes_.push_back(std::move(request));
        if (!running_) {
            running_ = true;
            need_schedule = true;
        }
    }
    if (need_schedule) {
        schedule_drain_();
    }
    return true;
}

void ReplicaExecutor::close(const Status& status) {
    std::deque<PendingTask> tasks;
    std::vector<WriteRequest> writes;
    Status final_status;
    {
        std::lock_guard lock(mutex_);
        active_ = false;
        if (!closed_) {
            closed_ = true;
            close_status_ = status.fail() ? status : Status::ERROR("replica executor is stopped");
        }
        final_status = close_status_;
        tasks.swap(pending_tasks_);
        writes.swap(pending_writes_);
    }
    cancel_batch_(tasks, 0, writes, final_status);
}

void ReplicaExecutor::close_and_wait(const Status& status) {
    close(status);
    std::unique_lock lock(mutex_);
    idle_cv_.wait(lock, [this]() { return !running_; });
}

bool ReplicaExecutor::active() const {
    std::lock_guard lock(mutex_);
    return active_ && !closed_;
}

bool ReplicaExecutor::closed() const {
    std::lock_guard lock(mutex_);
    return closed_;
}

Status ReplicaExecutor::close_status() const {
    std::lock_guard lock(mutex_);
    return close_status_;
}

void ReplicaExecutor::schedule_drain_() {
    if (pool_.submit([this]() { drain_(); })) {
        return;
    }

    std::deque<PendingTask> tasks;
    std::vector<WriteRequest> writes;
    Status final_status;
    {
        std::lock_guard lock(mutex_);
        active_ = false;
        if (!closed_) {
            closed_ = true;
            close_status_ = Status::ERROR("replica worker pool is stopped");
        }
        final_status = close_status_;
        running_ = false;
        tasks.swap(pending_tasks_);
        writes.swap(pending_writes_);
    }
    idle_cv_.notify_all();
    cancel_batch_(tasks, 0, writes, final_status);
}

void ReplicaExecutor::cancel_batch_(std::deque<PendingTask>& tasks, size_t start_index,
                                   std::vector<WriteRequest>& writes, const Status& status) {
    for (size_t i = start_index; i < tasks.size(); ++i) {
        if (tasks[i].on_cancel) {
            tasks[i].on_cancel(status);
        }
    }
    for (WriteRequest& req : writes) {
        if (req.callback) {
            req.callback(status);
        }
    }
    tasks.clear();
    writes.clear();
}

void ReplicaExecutor::drain_() {
    std::deque<PendingTask> tasks;
    std::vector<WriteRequest> writes;
    {
        std::lock_guard lock(mutex_);
        if (closed_) {
            running_ = false;
            idle_cv_.notify_all();
            return;
        }
        tasks.swap(pending_tasks_);
        if (!pending_writes_.empty()) {
            const size_t batch_size = std::min(pending_writes_.size(), max_write_batch_);
            writes.reserve(batch_size);
            for (size_t i = 0; i < batch_size; ++i) {
                writes.push_back(std::move(pending_writes_[i]));
            }
            pending_writes_.erase(pending_writes_.begin(),
                                  pending_writes_.begin() + static_cast<std::ptrdiff_t>(batch_size));
        }
        if (tasks.empty() && writes.empty()) {
            running_ = false;
            idle_cv_.notify_all();
            return;
        }
    }

    for (size_t i = 0; i < tasks.size(); ++i) {
        if (closed()) {
            cancel_batch_(tasks, i, writes, close_status());
            break;
        }
        tasks[i].run();
    }

    if (!writes.empty()) {
        if (closed()) {
            std::deque<PendingTask> empty_tasks;
            cancel_batch_(empty_tasks, 0, writes, close_status());
        } else if (write_batch_handler_) {
            write_batch_handler_(std::move(writes));
        }
    }

    bool need_resubmit = false;
    {
        std::lock_guard lock(mutex_);
        if (closed_ || (pending_tasks_.empty() && pending_writes_.empty())) {
            running_ = false;
            idle_cv_.notify_all();
            return;
        }
        need_resubmit = true;
    }

    if (need_resubmit) {
        schedule_drain_();
    }
}

}  // namespace adviskv::storage
