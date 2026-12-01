#include "storage/replica/replica_manager.h"

#include <filesystem>
#include <string>

#include <gtest/gtest.h>

#include "common/constants.h"
#include "common/path.h"
#include "storage/model/param.h"
#include "test/test_env.h"

namespace fs = std::filesystem;

namespace adviskv::storage {
namespace {

class ReplicaManagerTest : public ::testing::Test {
protected:
    void SetUp() override {
        base_dir_ = adviskv::test::make_unique_test_dir("replica_manager", sequence_++);
        ASSERT_TRUE(fs::create_directories(base_dir_));
    }

    void TearDown() override {
        std::error_code ec;
        fs::remove_all(base_dir_, ec);
    }

    ReplicaInitParam make_param_(ReplicaID id, int32_t timeout = K_DEFAULT_RAFT_RPC_TIMEOUT_MS) const {
        return ReplicaInitParam{id,
                                EngineType::MAP,
                                Endpoint{"127.0.0.1", 18080},
                                {PeerMember{"node-1", id, Endpoint{"127.0.0.1", 18080}}},
                                ReplicaRuntimeOptions{base_dir_.string(), timeout}};
    }

    static inline int sequence_{0};
    fs::path base_dir_;
};

TEST_F(ReplicaManagerTest, EmptyManagerReturnsNoViewsAndRejectsMissingRequests) {
    ReplicaManager manager(base_dir_.string());
    EXPECT_TRUE(manager.list_replica_views().empty());
    EXPECT_FALSE(manager.get_replica_view({1, 1, 1}));
    EXPECT_FALSE(manager.get_replica_view_by_shard({1, 1}));
    EXPECT_EQ(manager.put({1, 1, 1}, PutParam{"k", "v", "req"}).code(), StatusCode::REPLICA_NOT_FOUND);
    EXPECT_EQ(manager.get_data_dir(), base_dir_.string());
}

TEST_F(ReplicaManagerTest, AddReplicaPublishesOneConsistentView) {
    ReplicaManager manager(base_dir_.string());
    ReplicaID id{7, 3, 0};
    ASSERT_TRUE(manager.add_replica(make_param_(id)).ok());

    auto by_id = manager.get_replica_view(id);
    auto by_shard = manager.get_replica_view_by_shard(id.get_shard_id());
    ASSERT_TRUE(by_id);
    ASSERT_TRUE(by_shard);
    EXPECT_EQ(by_id->replica_id, id);
    EXPECT_EQ(by_id->shard_id, id.get_shard_id());
    EXPECT_EQ(by_id->status, ReplicaStatus::READY);
    EXPECT_EQ(by_shard->replica_id, id);
    ASSERT_EQ(manager.list_replica_views().size(), 1U);
}

TEST_F(ReplicaManagerTest, RejectsDuplicateReplicaAndDuplicateShard) {
    ReplicaManager manager(base_dir_.string());
    ReplicaID id{9, 1, 0};
    ASSERT_TRUE(manager.add_replica(make_param_(id)).ok());
    EXPECT_TRUE(manager.add_replica(make_param_(id)).ok());
    EXPECT_EQ(manager.add_replica(make_param_({9, 1, 1})).code(), StatusCode::ALREADY_EXIST);
}

TEST_F(ReplicaManagerTest, DuplicateReplicaIgnoresRuntimeOnlyDifferences) {
    ReplicaManager manager(base_dir_.string());
    ReplicaID id{9, 1, 0};
    ASSERT_TRUE(manager.add_replica(make_param_(id, 1000)).ok());
    EXPECT_TRUE(manager.add_replica(make_param_(id, 250)).ok());
}

TEST_F(ReplicaManagerTest, DeleteStopsOperationsBeforeRemovingItsViewAndFiles) {
    ReplicaManager manager(base_dir_.string());
    ReplicaID id{5, 2, 0};
    ASSERT_TRUE(manager.add_replica(make_param_(id)).ok());
    const fs::path dir = adviskv::replica_dir(base_dir_, id);
    ASSERT_TRUE(fs::exists(dir));

    ASSERT_TRUE(manager.delete_replica(id).ok());
    EXPECT_FALSE(manager.get_replica_view(id));
    EXPECT_FALSE(manager.get_replica_view_by_shard(id.get_shard_id()));
    EXPECT_TRUE(manager.list_replica_views().empty());
    EXPECT_FALSE(fs::exists(dir));
    EXPECT_EQ(manager.put(id, PutParam{"k", "v", "after-delete"}).code(), StatusCode::REPLICA_NOT_FOUND);
}

TEST_F(ReplicaManagerTest, RecoverScansMetadataAndRebuildsViews) {
    ReplicaID id{12, 4, 0};
    {
        ReplicaManager manager(base_dir_.string());
        ASSERT_TRUE(manager.add_replica(make_param_(id)).ok());
    }

    ReplicaManager recovered(base_dir_.string());
    recovered.recover();
    auto by_id = recovered.get_replica_view(id);
    auto by_shard = recovered.get_replica_view_by_shard(id.get_shard_id());
    ASSERT_TRUE(by_id);
    ASSERT_TRUE(by_shard);
    EXPECT_EQ(by_id->replica_id, id);
    EXPECT_EQ(by_shard->replica_id, id);
    EXPECT_EQ(recovered.list_replica_views().size(), 1U);
}

}  // namespace
}  // namespace adviskv::storage
