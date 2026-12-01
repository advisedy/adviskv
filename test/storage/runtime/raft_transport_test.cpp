#include "storage/runtime/raft_transport.h"

#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "common/path.h"
#include "common/pause_point.h"
#include "storage/raft/state_machine/kv_state_machine.h"
#include "test/storage/persist/replica_store_test_util.h"
#include "test/storage/persist/snapshot_test_util.h"
#include "test/test_env.h"

namespace fs = std::filesystem;

namespace adviskv::storage {
namespace {

TEST(RaftTransportTest, SubmitRejectedStillInvokesSnapshotCallback) {
    const fs::path dir = adviskv::test::make_unique_test_dir("transport_reject", 0);
    ASSERT_TRUE(fs::create_directories(dir));

    TestReplicaStore persist(dir.string(), ReplicaID{101, 7, 0});
    ASSERT_TRUE(persist.init().ok());
    KvStateMachine sm(EngineType::MAP);
    ASSERT_TRUE(sm.apply(LogEntry{1, 1, WriteOpType::PUT, "k", "v"}).ok());
    ASSERT_TRUE(test::write_state_machine_snapshot(persist.snapshot(), sm, SnapshotHeader{1, 1, {}}).ok());

    std::unique_ptr<SnapshotFileReader> reader;
    bool exists = false;
    ASSERT_TRUE(persist.snapshot().open_reader(reader, exists).ok());
    ASSERT_TRUE(exists);

    RaftTransport transport(50);
    transport.start(1);
    transport.stop();

    bool called = false;
    Status cb_status = Status::OK();
    PeerMember target{"peer", ReplicaID{101, 7, 1}, Endpoint{"127.0.0.1", 50052}};
    InstallSnapshotParam param{ReplicaID{101, 7, 0}, target.replica_id, 3, 1, 1, 0, "", false};
    transport.send_install_snapshot(target, param, std::move(reader),
                                    [&](const Status& st, const InstallSnapshotResult&) {
                                        called = true;
                                        cb_status = st;
                                    });
    EXPECT_TRUE(called);
    EXPECT_TRUE(cb_status.fail());

    fs::remove_all(dir);
}

TEST(RaftTransportTest, ConcurrentSnapshotSendsAreNotSerializedByTransport) {
    const fs::path dir = adviskv::test::make_unique_test_dir("transport_concurrent", 0);
    ASSERT_TRUE(fs::create_directories(dir));

    TestReplicaStore persist(dir.string(), ReplicaID{101, 7, 0});
    ASSERT_TRUE(persist.init().ok());
    KvStateMachine sm(EngineType::MAP);
    ASSERT_TRUE(sm.apply(LogEntry{1, 1, WriteOpType::PUT, "k", "v"}).ok());
    ASSERT_TRUE(test::write_state_machine_snapshot(persist.snapshot(), sm, SnapshotHeader{1, 1, {}}).ok());

    std::unique_ptr<SnapshotFileReader> r1;
    std::unique_ptr<SnapshotFileReader> r2;
    bool e1 = false;
    bool e2 = false;
    ASSERT_TRUE(persist.snapshot().open_reader(r1, e1).ok() && e1);
    ASSERT_TRUE(persist.snapshot().open_reader(r2, e2).ok() && e2);

    std::mutex rpc_mu;
    std::condition_variable rpc_cv;
    bool released = false;
    int call_count = 0;

    std::mutex mu;
    std::condition_variable cv;
    int done_count = 0;

    RaftTransport transport(
            250, [&](const PeerMember&, const InstallSnapshotParam& param, int32_t, InstallSnapshotResult& result) {
                std::unique_lock lock(rpc_mu);
                ++call_count;
                rpc_cv.notify_all();
                rpc_cv.wait(lock, [&] { return released; });
                result.term = param.term;
                result.status = Status::OK();
                result.snapshot_watermark = param.snapshot_index;
                return Status::OK();
            });
    struct ReleaseOnExit {
        std::mutex& mu;
        std::condition_variable& cv;
        bool& released;
        ~ReleaseOnExit() {
            std::lock_guard lock(mu);
            released = true;
            cv.notify_all();
        }
    } release_guard{rpc_mu, rpc_cv, released};
    transport.start(2);

    PeerMember target{"peer", ReplicaID{101, 7, 1}, Endpoint{"127.0.0.1", 50052}};
    InstallSnapshotParam param{ReplicaID{101, 7, 0}, target.replica_id, 3, 1, 1, 0, "", false};

    auto on_done = [&](const Status& st, const InstallSnapshotResult& res) {
        EXPECT_TRUE(st.ok());
        EXPECT_TRUE(res.status.ok());
        std::lock_guard lock(mu);
        ++done_count;
        cv.notify_all();
    };

    transport.send_install_snapshot(target, param, std::move(r1), on_done);
    {
        std::unique_lock lock(rpc_mu);
        ASSERT_TRUE(rpc_cv.wait_for(lock, Milliseconds(1000), [&] { return call_count >= 1; }));
    }
    transport.send_install_snapshot(target, param, std::move(r2), on_done);
    {
        std::unique_lock lock(rpc_mu);
        ASSERT_TRUE(rpc_cv.wait_for(lock, Milliseconds(1000), [&] { return call_count >= 2; }));
        released = true;
        rpc_cv.notify_all();
    }

    std::unique_lock lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2), [&] { return done_count == 2; }));
    {
        std::lock_guard rpc_lock(rpc_mu);
        EXPECT_EQ(call_count, 2);
    }

    fs::remove_all(dir);
}

TEST(RaftTransportTest, AllSnapshotChunksComeFromSameOpenedFileVersion) {
    const fs::path dir = adviskv::test::make_unique_test_dir("transport_version", 0);
    ASSERT_TRUE(fs::create_directories(dir));

    TestReplicaStore persist(dir.string(), ReplicaID{101, 7, 0});
    ASSERT_TRUE(persist.init().ok());

    KvStateMachine sm_s(EngineType::MAP);
    ASSERT_TRUE(sm_s.apply(LogEntry{1, 2, WriteOpType::PUT, "s-one", "1"}).ok());
    ASSERT_TRUE(sm_s.apply(LogEntry{1, 3, WriteOpType::PUT, "s-two", "2"}).ok());
    ASSERT_TRUE(test::write_state_machine_snapshot(persist.snapshot(), sm_s, SnapshotHeader{3, 1, {}}).ok());

    const fs::path snap_path = adviskv::snapshot_file(adviskv::replica_dir(dir, ReplicaID{101, 7, 0}));
    auto read_all = [](const fs::path& p) -> std::string {
        std::ifstream in(p, std::ios::binary);
        std::ostringstream ss;
        ss << in.rdbuf();
        return ss.str();
    };
    const std::string s_content = read_all(snap_path);
    ASSERT_GT(s_content.size(), 4U);

    std::unique_ptr<SnapshotFileReader> reader;
    bool exists = false;
    ASSERT_TRUE(persist.snapshot().open_reader(reader, exists).ok() && exists);

    struct Chunk {
        uint64_t offset;
        std::string data;
        bool done;
    };
    std::mutex chunk_mu;
    std::vector<Chunk> chunks;
    RaftTransport transport(
            250, [&](const PeerMember&, const InstallSnapshotParam& param, int32_t, InstallSnapshotResult& result) {
                std::lock_guard lock(chunk_mu);
                chunks.push_back(Chunk{param.offset, param.data, param.done});
                result.term = param.term;
                result.status = Status::OK();
                result.snapshot_watermark = param.snapshot_index;
                return Status::OK();
            });

    testhook::PausePointRegistry::instance().register_point("raft_sender.after_first_chunk", [&persist]() {
        KvStateMachine sm_t(EngineType::MAP);
        EXPECT_TRUE(sm_t.apply(LogEntry{2, 100, WriteOpType::PUT, "t-key", "long-t-value"}).ok());
        EXPECT_TRUE(test::write_state_machine_snapshot(persist.snapshot(), sm_t, SnapshotHeader{100, 2, {}}).ok());
        return false;
    });
    struct Unregister {
        ~Unregister() { testhook::PausePointRegistry::instance().unregister_point("raft_sender.after_first_chunk"); }
    } guard;

    PeerMember target{"peer", ReplicaID{101, 7, 1}, Endpoint{"127.0.0.1", 50052}};
    InstallSnapshotParam param{ReplicaID{101, 7, 0}, target.replica_id, 3, 3, 1, 0, "", false};
    InstallSnapshotResult result;
    ASSERT_TRUE(transport.send_install_snapshot_sync(target, param, *reader, result).ok());
    ASSERT_TRUE(result.status.ok());

    ASSERT_FALSE(chunks.empty());
    std::string assembled;
    for (const auto& c : chunks) {
        EXPECT_EQ(c.offset, assembled.size());
        assembled += c.data;
    }
    EXPECT_TRUE(chunks.back().done);
    EXPECT_EQ(assembled, s_content);
    EXPECT_NE(read_all(snap_path), s_content);

    fs::remove_all(dir);
}

}  // namespace
}  // namespace adviskv::storage
