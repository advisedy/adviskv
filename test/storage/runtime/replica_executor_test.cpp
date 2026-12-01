#include "storage/runtime/replica_executor.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/thread_pool.h"

namespace adviskv::storage {
namespace {

WriteRequest make_write(const std::string& id, WriteCallback cb) {
    return WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", id}, std::move(cb)};
}

TEST(ReplicaExecutorTest, RejectsBeforeStartAndAfterClose) {
    ThreadPool pool(2);
    ReplicaExecutor executor(pool, [](std::vector<WriteRequest>) {});

    bool ran = false;
    EXPECT_FALSE(executor.post_task([&] { ran = true; }));
    EXPECT_FALSE(executor.post_write(make_write("r1", [](const Status&) {})));
    EXPECT_FALSE(ran);

    executor.start();
    executor.close_and_wait(Status::ERROR("stopped"));

    EXPECT_FALSE(executor.post_task([&] { ran = true; }));
    EXPECT_FALSE(executor.post_write(make_write("r2", [](const Status&) {})));
    EXPECT_FALSE(ran);
}

TEST(ReplicaExecutorTest, CloseBeforeStartPreventsActivation) {
    ThreadPool pool(2);
    ReplicaExecutor executor(pool, [](std::vector<WriteRequest>) {});

    executor.close_and_wait(Status::IS_FAULTED("faulted"));
    executor.start();

    EXPECT_FALSE(executor.active());
    EXPECT_TRUE(executor.closed());
    EXPECT_EQ(executor.close_status().code(), StatusCode::IS_FAULTED);
    EXPECT_FALSE(executor.post_task([] {}));
}

TEST(ReplicaExecutorTest, SerializesConcurrentTasksAcrossPoolWorkers) {
    ThreadPool pool(4);
    std::atomic<int> in_flight{0};
    std::atomic<int> max_in_flight{0};
    std::atomic<int> completed{0};
    std::mutex mu;
    std::condition_variable cv;

    ReplicaExecutor executor(pool, [](std::vector<WriteRequest>) {});
    executor.start();

    constexpr int kTasks = 200;
    for (int i = 0; i < kTasks; ++i) {
        ASSERT_TRUE(executor.post_task([&] {
            int cur = ++in_flight;
            int prev = max_in_flight.load();
            while (cur > prev && !max_in_flight.compare_exchange_weak(prev, cur)) {
            }
            std::this_thread::yield();
            --in_flight;
            if (++completed == kTasks) {
                std::lock_guard lock(mu);
                cv.notify_all();
            }
        }));
    }

    std::unique_lock lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] { return completed.load() == kTasks; }));
    EXPECT_EQ(max_in_flight.load(), 1);
}

TEST(ReplicaExecutorTest, BatchesWritesUpToConfiguredLimit) {
    ThreadPool pool(2);
    std::mutex mu;
    std::condition_variable cv;
    bool blocker_entered = false;
    bool blocker_release = false;
    std::vector<size_t> batch_sizes;
    int total_writes = 0;

    ReplicaExecutor executor(
            pool,
            [&](std::vector<WriteRequest> batch) {
                std::lock_guard lock(mu);
                batch_sizes.push_back(batch.size());
                total_writes += static_cast<int>(batch.size());
                for (WriteRequest& req : batch) {
                    if (req.callback) req.callback(Status::OK());
                }
                cv.notify_all();
            },
            3);
    executor.start();

    ASSERT_TRUE(executor.post_task([&] {
        std::unique_lock lock(mu);
        blocker_entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return blocker_release; });
    }));

    {
        std::unique_lock lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] { return blocker_entered; }));
    }

    int ok_count = 0;
    for (int i = 0; i < 7; ++i) {
        ASSERT_TRUE(executor.post_write(make_write("rid-" + std::to_string(i), [&](const Status& st) {
            if (st.ok()) ++ok_count;
        })));
    }

    {
        std::lock_guard lock(mu);
        blocker_release = true;
        cv.notify_all();
    }

    {
        std::unique_lock lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] { return total_writes == 7; }));
    }

    EXPECT_EQ(ok_count, 7);
    EXPECT_EQ(batch_sizes, (std::vector<size_t>{3, 3, 1}));
}

TEST(ReplicaExecutorTest, CloseCancelsQueuedTasksAndWritesWithCloseStatus) {
    ThreadPool pool(2);
    std::mutex mu;
    std::condition_variable cv;
    bool blocker_entered = false;
    bool blocker_release = false;

    ReplicaExecutor executor(pool, [](std::vector<WriteRequest>) {});
    executor.start();

    ASSERT_TRUE(executor.post_task([&] {
        std::unique_lock lock(mu);
        blocker_entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return blocker_release; });
    }));

    {
        std::unique_lock lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] { return blocker_entered; }));
    }

    Status task_cancel_status = Status::OK();
    Status write_cancel_status = Status::OK();
    bool task_ran = false;

    ASSERT_TRUE(executor.post_task(
            [&] { task_ran = true; },
            [&](const Status& st) {
                std::lock_guard lock(mu);
                task_cancel_status = st;
                cv.notify_all();
            }));
    ASSERT_TRUE(executor.post_write(make_write("w-cancel", [&](const Status& st) {
        std::lock_guard lock(mu);
        write_cancel_status = st;
        cv.notify_all();
    })));

    executor.close(Status::IS_FAULTED("disk error"));

    {
        std::unique_lock lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] {
            return task_cancel_status.fail() && write_cancel_status.fail();
        }));
    }
    EXPECT_FALSE(task_ran);
    EXPECT_EQ(task_cancel_status.code(), StatusCode::IS_FAULTED);
    EXPECT_EQ(write_cancel_status.code(), StatusCode::IS_FAULTED);

    {
        std::lock_guard lock(mu);
        blocker_release = true;
        cv.notify_all();
    }
    executor.close_and_wait(Status::IS_FAULTED("disk error"));
}

TEST(ReplicaExecutorTest, CloseInsideRunningTaskCancelsRemainingBatchItems) {
    ThreadPool pool(2);
    std::mutex mu;
    std::condition_variable cv;
    bool blocker_entered = false;
    bool blocker_release = false;

    ReplicaExecutor executor(pool, [](std::vector<WriteRequest>) {});
    executor.start();

    ASSERT_TRUE(executor.post_task([&] {
        std::unique_lock lock(mu);
        blocker_entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return blocker_release; });
    }));

    {
        std::unique_lock lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] { return blocker_entered; }));
    }

    Status second_task_status = Status::OK();
    Status queued_write_status = Status::OK();
    bool second_task_ran = false;

    ASSERT_TRUE(executor.post_task([&] { executor.close(Status::IS_FAULTED("fault in batch")); }));
    ASSERT_TRUE(executor.post_task(
            [&] { second_task_ran = true; },
            [&](const Status& st) {
                std::lock_guard lock(mu);
                second_task_status = st;
                cv.notify_all();
            }));
    ASSERT_TRUE(executor.post_write(make_write("w-in-batch", [&](const Status& st) {
        std::lock_guard lock(mu);
        queued_write_status = st;
        cv.notify_all();
    })));

    {
        std::lock_guard lock(mu);
        blocker_release = true;
        cv.notify_all();
    }

    {
        std::unique_lock lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] {
            return second_task_status.fail() && queued_write_status.fail();
        }));
    }
    EXPECT_FALSE(second_task_ran);
    EXPECT_EQ(second_task_status.code(), StatusCode::IS_FAULTED);
    EXPECT_EQ(queued_write_status.code(), StatusCode::IS_FAULTED);
}

}  // namespace
}  // namespace adviskv::storage
