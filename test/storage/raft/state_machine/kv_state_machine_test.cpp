#include "storage/raft/state_machine/kv_state_machine.h"

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "storage/model/model.h"
#include "storage/persist/snapshot_store.h"
#include "test/storage/persist/replica_store_test_util.h"
#include "test/storage/persist/snapshot_test_util.h"
#include "test/test_env.h"

namespace adviskv::storage {
namespace {

namespace fs = std::filesystem;

LogEntry make_entry(Term term, LogIndex index, WriteOpType op_type, std::string key, std::string value) {
    return LogEntry{term, index, op_type, std::move(key), std::move(value)};
}

class KvStateMachineTest : public ::testing::Test {
protected:
    void SetUp() override {
        base_dir_ = adviskv::test::make_unique_test_dir("kv_state_machine", sequence_++);
        ASSERT_TRUE(fs::create_directories(base_dir_)) << base_dir_.string();
    }

    void TearDown() override {
        std::error_code ec;
        fs::remove_all(base_dir_, ec);
    }

    TestReplicaStore make_engine_() const { return TestReplicaStore(base_dir_.string(), ReplicaID{1, 1, 0}); }

private:
    static inline int sequence_{0};
    fs::path base_dir_;
};

TEST_F(KvStateMachineTest, StableHashCanBeCleared) {
    StableHash64 hash;
    hash.append("value");
    hash.clear();

    StableHash64 fresh_hash;
    EXPECT_EQ(hash.get_hash(), fresh_hash.get_hash());
}

// 测试状态机的 PUT、DEL、NONE 操作。
TEST_F(KvStateMachineTest, ApplyPutDeleteAndNoneUpdateState) {
    KvStateMachine state_machine(EngineType::MAP);

    Status status = state_machine.apply(make_entry(1, 1, WriteOpType::PUT, "k1", "v1")).status;
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);

    Value value;
    status = state_machine.get("k1", value);
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);
    EXPECT_EQ(value, "v1");

    status = state_machine.apply(make_entry(2, 2, WriteOpType::DEL, "k1", "")).status;
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);
    status = state_machine.get("k1", value);
    EXPECT_FALSE(status.ok());

    status = state_machine.apply(make_entry(3, 3, WriteOpType::NONE, "", "")).status;
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);
}

// 状态机做快照后，新创建的状态机通过restore应能恢复快照中的数据
TEST_F(KvStateMachineTest, SnapshotAndRestoreRoundTrip) {
    KvStateMachine source(EngineType::MAP);
    ASSERT_TRUE(source.apply(make_entry(4, 10, WriteOpType::PUT, "a", "1")).ok());
    ASSERT_TRUE(source.apply(make_entry(4, 11, WriteOpType::PUT, "b", "2")).ok());

    TestReplicaStore persist = make_engine_();
    ASSERT_TRUE(persist.init().ok());
    ASSERT_TRUE(test::write_state_machine_snapshot(persist.snapshot(), source, SnapshotHeader{11, 4, {}}).ok());

    SnapshotHeaderPtr snapshot = std::make_shared<SnapshotHeader>();
    ASSERT_TRUE(persist.snapshot().load_header(snapshot).ok());
    ASSERT_NE(snapshot, nullptr);
    EXPECT_EQ(snapshot->apply_index, 11);
    EXPECT_EQ(snapshot->apply_term, 4);

    KvStateMachine restored(EngineType::MAP);
    ReplicaStore::RecoverResult recovered;
    ASSERT_TRUE(persist.recover(recovered).ok());
    ASSERT_TRUE(recovered.snapshot);
    Status status = restored.restore(*recovered.snapshot);
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);

    Value value;
    status = restored.get("a", value);
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);
    EXPECT_EQ(value, "1");

    status = restored.get("b", value);
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);
    EXPECT_EQ(value, "2");
}

TEST_F(KvStateMachineTest, CapturedSnapshotIsIndependentFromLaterApply) {
    KvStateMachine source(EngineType::MAP);
    ASSERT_TRUE(source.apply(make_entry(4, 10, WriteOpType::PUT, "before", "v1")).ok());

    SnapshotData snapshot_data;
    ASSERT_TRUE(source.capture_snapshot(snapshot_data).ok());
    snapshot_data.header = SnapshotHeader{10, 4, {}};
    ASSERT_TRUE(source.apply(make_entry(4, 11, WriteOpType::PUT, "after", "v2")).ok());

    bool unused_published = false;

    TestReplicaStore persist = make_engine_();
    ASSERT_TRUE(persist.init().ok());
    ASSERT_TRUE(persist.snapshot().write_local_snapshot_candidate(snapshot_data).ok());
    ASSERT_TRUE(persist.snapshot().publish_local_snapshot(snapshot_data.header.apply_index, unused_published).ok());

    SnapshotHeaderPtr snapshot = std::make_shared<SnapshotHeader>();
    ASSERT_TRUE(persist.snapshot().load_header(snapshot).ok());
    EXPECT_EQ(snapshot->apply_index, 10);
    EXPECT_EQ(snapshot->apply_term, 4);

    std::vector<KV> kvs;
    ASSERT_TRUE(test::for_each_snapshot_kv(persist.snapshot(), [&kvs](const Key& key, const Value& value) {
                    kvs.emplace_back(key, value);
                    return Status::OK();
                }).ok());
    EXPECT_EQ(kvs, (std::vector<KV>{{"before", "v1"}}));
}

// restore应替换状态机中的全部数据，旧key应被清除，新key应可读
TEST_F(KvStateMachineTest, RestoreReplacesExistingData) {
    KvStateMachine state_machine(EngineType::MAP);
    ASSERT_TRUE(state_machine.apply(make_entry(1, 1, WriteOpType::PUT, "old", "x")).ok());

    SnapshotData snapshot;
    snapshot.header = SnapshotHeader{20, 5, {}};
    snapshot.kvs = {{"new", "y"}};
    Status status = state_machine.restore(snapshot);
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);

    Value value;
    status = state_machine.get("old", value);
    EXPECT_FALSE(status.ok());

    status = state_machine.get("new", value);
    ASSERT_TRUE(status.ok()) << test::status_debug_string(status);
    EXPECT_EQ(value, "y");
}

// apply 时登记 request_id；同一 request_id 再次出现则跳过业务写。
TEST_F(KvStateMachineTest, RequestIdIsRecordedOnApply) {
    KvStateMachine state_machine(EngineType::MAP);

    LogEntry first = make_entry(1, 1, WriteOpType::PUT, "idempotent-key", "v1");
    first.request_id = "request-1";
    ASSERT_TRUE(state_machine.apply(first).ok());

    const auto* record = state_machine.find_request("request-1");
    ASSERT_NE(record, nullptr);
    EXPECT_EQ(record->payload_hash, RequestRecord::request_payload_hash(first));

    LogEntry different = first;
    different.op_type = WriteOpType::DEL;
    different.value.clear();
    EXPECT_EQ(record->retry_status(RequestRecord::request_payload_hash(different)).code(), StatusCode::INVALID_ARGUMENT);

    LogEntry again = first;
    again.term = 2;
    again.index = 2;
    again.value = "v2";
    ApplyResult again_res = state_machine.apply(again);
    ASSERT_TRUE(again_res.ok());
    EXPECT_EQ(again_res.op_status.code(), StatusCode::INVALID_ARGUMENT);

    Value value;
    ASSERT_TRUE(state_machine.get("idempotent-key", value).ok());
    EXPECT_EQ(value, "v1");
    record = state_machine.find_request("request-1");
    ASSERT_NE(record, nullptr);
    EXPECT_EQ(record->payload_hash, RequestRecord::request_payload_hash(first));
}

TEST_F(KvStateMachineTest, SnapshotRestoresRequestIdRecords) {
    KvStateMachine source(EngineType::MAP);
    LogEntry entry = make_entry(4, 10, WriteOpType::PUT, "snap-key", "snap-value");
    entry.request_id = "snap-request";
    ASSERT_TRUE(source.apply(entry).ok());

    TestReplicaStore persist = make_engine_();
    ASSERT_TRUE(persist.init().ok());
    ASSERT_TRUE(test::write_state_machine_snapshot(persist.snapshot(), source, SnapshotHeader{10, 4, {}}).ok());

    SnapshotHeaderPtr snapshot = std::make_shared<SnapshotHeader>();
    ASSERT_TRUE(persist.snapshot().load_header(snapshot).ok());
    KvStateMachine restored(EngineType::MAP);
    ReplicaStore::RecoverResult recovered;
    ASSERT_TRUE(persist.recover(recovered).ok());
    ASSERT_TRUE(recovered.snapshot);
    Status restore_status = restored.restore(*recovered.snapshot);
    ASSERT_TRUE(restore_status.ok()) << test::status_debug_string(restore_status);

    const auto* record = restored.find_request("snap-request");
    ASSERT_NE(record, nullptr);
    EXPECT_EQ(record->payload_hash, RequestRecord::request_payload_hash(entry));
    EXPECT_TRUE(restored.apply(entry).ok());
    Value value;
    ASSERT_TRUE(restored.get("snap-key", value).ok());
    EXPECT_EQ(value, "snap-value");
}

TEST_F(KvStateMachineTest, EmptySnapshotReplacesKvAndRequestHistory) {
    KvStateMachine machine(EngineType::MAP);
    auto entry = make_entry(1, 1, WriteOpType::PUT, "old", "v");
    entry.request_id = "old-request";
    ASSERT_TRUE(machine.apply(entry).ok());
    ASSERT_TRUE(machine.restore(SnapshotData{}).ok());
    Value value;
    EXPECT_EQ(machine.get("old", value).code(), StatusCode::KEY_NOT_FOUND);
    EXPECT_EQ(machine.find_request("old-request"), nullptr);
}

TEST_F(KvStateMachineTest, InvalidSnapshotRequestRecordIsRejectedBeforeReplacingData) {
    KvStateMachine machine(EngineType::MAP);
    ASSERT_TRUE(machine.apply(make_entry(1, 1, WriteOpType::PUT, "old", "v")).ok());
    SnapshotData snapshot;
    snapshot.kvs = {{"new", "value"}};
    snapshot.request_records.push_back(RequestRecord{});
    EXPECT_EQ(machine.restore(snapshot).code(), StatusCode::INVALID_ARGUMENT);
    Value value;
    ASSERT_TRUE(machine.get("old", value).ok());
    EXPECT_EQ(value, "v");
    EXPECT_EQ(machine.get("new", value).code(), StatusCode::KEY_NOT_FOUND);
}

}  // namespace
}  // namespace adviskv::storage
