#include <algorithm>
#include <deque>
#include <filesystem>
#include <type_traits>
#include <utility>

#include <gtest/gtest.h>

#include "common/completion.h"
#include "common/constants.h"
#include "common/path.h"
#include "common/pause_point.h"
#include "storage/engine/map_engine.h"
#include "storage/replica/replica.h"
#include "test/storage/persist/replica_store_test_util.h"
#include "test/storage/persist/snapshot_test_util.h"
#include "test/storage/raft/core/raft_core_test_access.h"
#include "test/test_env.h"

namespace adviskv::storage {

class KvStateMachineTestPeer {
public:
    static void use_engine(KvStateMachine& machine, std::unique_ptr<KVEngine> engine) {
        machine.engine_ = std::move(engine);
    }
};

class ReplicaTestPeer {
public:
    static void use_engine(Replica& replica, std::unique_ptr<KVEngine> engine) {
        KvStateMachineTestPeer::use_engine(replica.state_machine_, std::move(engine));
    }
    static void track_ready_read(Replica& replica, const Key& key, ReadCallback callback, LogIndex index) {
        const uint64_t id = replica.pending_.allocate_read_id();
        replica.pending_.track_read(id, key, std::move(callback));
        replica.pending_.confirm_reads({ConfirmedRead{id, index}});
    }
    static LogIndex last_log_index(const Replica& replica) { return replica.raft_core_.last_log_index(); }
    static void reset_election_tick(Replica& replica, int32 value) {
        RaftCoreTestPeer::reset_election_tick(replica.raft_core_, value);
    }
};

namespace {

class FailingEngine : public MapEngine {
public:
    bool fail_read{false};
    bool fail_write{false};
    Status get(const Key& key, Value& value) override {
        return fail_read ? Status::ERROR("injected read error") : MapEngine::get(key, value);
    }
    Status put(const Key& key, const Value& value) override {
        return fail_write && key == "fail" ? Status::ERROR("injected write error") : MapEngine::put(key, value);
    }
};

class ReplicaCoreTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir_ = test::make_unique_test_dir("replica_core", sequence_++);
        ASSERT_TRUE(std::filesystem::create_directories(dir_));
    }

    void TearDown() override {
        std::error_code error;
        std::filesystem::remove_all(dir_, error);
    }

    ReplicaInitParam make_param_() const {
        ReplicaID self{101, 4, 0};
        std::vector<PeerMember> members{
                {"n0", self, {"127.0.0.1", 19000}},
                {"n1", ReplicaID{101, 4, 1}, {"127.0.0.1", 19001}},
                {"n2", ReplicaID{101, 4, 2}, {"127.0.0.1", 19002}},
        };
        return ReplicaInitParam{self, EngineType::MAP, members.front().endpoint, members,
                                ReplicaRuntimeOptions{dir_.string(), 1000, 1000}};
    }

    void elect_leader_(Replica& replica) const {
        ReplicaTestPeer::reset_election_tick(replica, 0);
        std::deque<ReplicaOutput> turns;
        turns.push_back(replica.on_tick());
        for (int round = 0; round < 16 && !turns.empty(); ++round) {
            auto output = std::move(turns.front());
            turns.pop_front();
            consume_client_replies(output.replies);
            for (const auto& outbound : output.messages) {
                const auto& message = outbound.message;
                if (message.type == RaftMessageType::PRE_VOTE) {
                    turns.push_back(replica.on_pre_vote_response(message.target.replica_id,
                                                                 PreVoteResult{replica.summary().current_term, true}));
                } else if (message.type == RaftMessageType::REQUEST_VOTE) {
                    turns.push_back(replica.on_vote_response(message.target.replica_id,
                                                             RequestVoteResult{message.vote_param.term, true}));
                }
            }
        }
        EXPECT_EQ(replica.summary().role, ReplicaRole::LEADER);
    }

    static inline int sequence_{0};
    std::filesystem::path dir_;
};

TEST_F(ReplicaCoreTest, WriteCompletesOnlyAfterQuorumCommitAndApply) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);

    bool completed = false;
    Status result = Status::ERROR("pending");
    ReplicaOutput proposal = replica.submit_writes(
            {WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "req-1"}, [&](const Status& status) {
                              completed = true;
                              result = status;
                          }}});
    EXPECT_FALSE(completed);
    EXPECT_TRUE(proposal.replies.empty());
    EXPECT_TRUE(proposal.summary == replica.summary());

    auto append = std::find_if(proposal.messages.begin(), proposal.messages.end(), [](const auto& outbound) {
        return outbound.message.type == RaftMessageType::APPEND_ENTRIES &&
               !outbound.message.append_param.entries.empty();
    });
    ASSERT_NE(append, proposal.messages.end());
    const AppendEntriesParam sent = append->message.append_param;
    const ReplicaID follower = append->message.target.replica_id;
    ReplicaOutput committed = replica.on_append_response(
            follower, sent,
            AppendEntriesResult{sent.term, true, sent.prev_log_index + static_cast<LogIndex>(sent.entries.size())});
    ASSERT_EQ(committed.replies.size(), 1U);
    EXPECT_TRUE(committed.summary == replica.summary());
    EXPECT_FALSE(completed);
    consume_client_replies(committed.replies);
    EXPECT_TRUE(completed);
    EXPECT_TRUE(result.ok());
    EXPECT_EQ(replica.summary().last_applied, replica.summary().commit_index);
}

TEST_F(ReplicaCoreTest, ReadCompletesAfterReadIndexQuorumAndApplyFence) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);

    Status write_status = Status::ERROR("pending");
    ReplicaOutput proposal =
            replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "req-read"},
                                                [&](const Status& status) { write_status = status; }}});
    const auto append = std::find_if(proposal.messages.begin(), proposal.messages.end(), [](const auto& outbound) {
        return outbound.message.type == RaftMessageType::APPEND_ENTRIES &&
               !outbound.message.append_param.entries.empty();
    });
    ASSERT_NE(append, proposal.messages.end());
    const AppendEntriesParam sent_write = append->message.append_param;
    ReplicaOutput committed = replica.on_append_response(append->message.target.replica_id, sent_write,
                                                         AppendEntriesResult{sent_write.term, true, 1});
    consume_client_replies(committed.replies);
    ASSERT_TRUE(write_status.ok());

    bool completed = false;
    Status read_status = Status::ERROR("pending");
    Value value;
    auto read_turn = replica.submit_read("k", [&](const Status& status, Value actual) {
        completed = true;
        read_status = status;
        value = std::move(actual);
    });
    ReplicaOutput read = std::move(read_turn.output);
    auto heartbeat = std::find_if(read.messages.begin(), read.messages.end(), [](const auto& outbound) {
        return outbound.message.type == RaftMessageType::APPEND_ENTRIES &&
               outbound.message.append_param.read_id != K_INVALID_READ_ID;
    });
    ASSERT_NE(heartbeat, read.messages.end());
    const auto read_param = heartbeat->message.append_param;
    ReplicaOutput read_done = replica.on_append_response(heartbeat->message.target.replica_id, read_param,
                                                         AppendEntriesResult{read_param.term, true, 0});
    ASSERT_EQ(read_done.replies.size(), 1U);
    EXPECT_FALSE(completed);
    consume_client_replies(read_done.replies);
    EXPECT_TRUE(completed);
    EXPECT_TRUE(read_status.ok());
    EXPECT_EQ(value, "v");
}

TEST_F(ReplicaCoreTest, PersistFailureFaultsReplicaAndFailsPendingWrite) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);

    Status write_status = Status::OK();
    ReplicaOutput proposal =
            replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "req-fault"},
                                                [&](const Status& status) { write_status = status; }}});
    ASSERT_FALSE(proposal.messages.empty());

    const auto replica_dir = adviskv::replica_dir(dir_, make_param_().replica_id);
    ASSERT_TRUE(
            std::filesystem::create_directory(adviskv::atomic_replace_temp_path(adviskv::raft_meta_file(replica_dir))));

    const ReplicaID peer{101, 4, 1};
    const Term next_term = replica.summary().current_term + 1;
    RequestVoteResult vote;
    auto turn = replica.handle_request_vote(
            RequestVoteParam{peer, make_param_().replica_id, next_term, 1, replica.summary().current_term}, vote);
    EXPECT_TRUE(turn.result.fail());
    EXPECT_TRUE(turn.output.summary == replica.summary());
    EXPECT_TRUE(turn.output.summary.faulted);
    EXPECT_FALSE(vote.vote_granted);
    EXPECT_TRUE(replica.is_faulted());
    ReplicaOutput faulted = std::move(turn.output);
    EXPECT_TRUE(faulted.messages.empty());
    ASSERT_EQ(faulted.replies.size(), 1U);
    consume_client_replies(faulted.replies);
    EXPECT_EQ(write_status.code(), StatusCode::IS_FAULTED);
}

TEST_F(ReplicaCoreTest, ReplyConsumptionIsMoveOnlyOrderedAndIdempotent) {
    static_assert(!std::is_copy_constructible_v<ClientReply>);
    std::vector<int> order;
    std::vector<ClientReply> replies;
    replies.emplace_back(WriteReply{[&](const Status& status) {
                                        EXPECT_TRUE(status.ok());
                                        order.push_back(1);
                                    },
                                    Status::OK()});
    replies.emplace_back(ReadReply{[&](const Status& status, Value value) {
                                       EXPECT_TRUE(status.ok());
                                       EXPECT_EQ(value, "v");
                                       order.push_back(2);
                                   },
                                   Status::OK(), "v"});
    consume_client_replies(replies);
    consume_client_replies(replies);
    EXPECT_EQ(order, (std::vector<int>{1, 2}));
}

TEST_F(ReplicaCoreTest, SingleNodeDedupConflictAndInvalidRequestsReturnExplicitReplies) {
    auto param = make_param_();
    param.members.resize(1);
    Replica replica(param);
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);
    std::vector<StatusCode> statuses;
    auto submit = [&](WriteProposal proposal) {
        const size_t before = statuses.size();
        auto output = replica.submit_writes(
                {WriteRequest{std::move(proposal), [&](const Status& status) { statuses.push_back(status.code()); }}});
        EXPECT_EQ(statuses.size(), before);
        EXPECT_EQ(output.replies.size(), 1U);
        consume_client_replies(output.replies);
    };
    submit(WriteProposal{WriteOpType::PUT, "k", "v", "request"});
    const auto index = ReplicaTestPeer::last_log_index(replica);
    submit(WriteProposal{WriteOpType::PUT, "k", "v", "request"});
    submit(WriteProposal{WriteOpType::PUT, "k", "different", "request"});
    EXPECT_EQ(ReplicaTestPeer::last_log_index(replica), index);
    submit(WriteProposal{WriteOpType::PUT, "bad", "v", {}});
    EXPECT_EQ(statuses, (std::vector<StatusCode>{StatusCode::OK, StatusCode::OK, StatusCode::INVALID_ARGUMENT,
                                                 StatusCode::INVALID_ARGUMENT}));
    EXPECT_FALSE(replica.is_faulted());
}

TEST_F(ReplicaCoreTest, CommittedRequestIdConflictDoesNotBlockFollowingWrites) {
    auto param = make_param_();
    param.members.resize(1);
    Replica replica(param);
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);

    std::vector<StatusCode> statuses;
    auto record = [&](const Status& status) { statuses.push_back(status.code()); };
    // 同一批里后一个请求在入日志时还看不到前一个的去重记录，冲突要到 apply 才能发现。
    auto output = replica.submit_writes({
            {WriteProposal{WriteOpType::PUT, "k", "first", "same-id"}, record},
            {WriteProposal{WriteOpType::PUT, "k", "conflict", "same-id"}, record},
            {WriteProposal{WriteOpType::PUT, "next", "applied", "next-id"}, record},
    });
    consume_client_replies(output.replies);
    EXPECT_EQ(statuses, (std::vector<StatusCode>{StatusCode::OK, StatusCode::INVALID_ARGUMENT, StatusCode::OK}));
    EXPECT_EQ(output.summary.last_applied, output.summary.commit_index);
    EXPECT_FALSE(replica.is_faulted());

    auto read = replica.submit_read("k", [](const Status& status, Value value) {
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(value, "first");
    });
    ASSERT_EQ(read.output.replies.size(), 1U);
    consume_client_replies(read.output.replies);
}

TEST_F(ReplicaCoreTest, CancellingReadConsumesTargetBeforeLateAck) {
    int calls = 0;
    auto three = make_param_();
    Replica group(three);
    ASSERT_TRUE(group.open().ok());
    elect_leader_(group);
    auto write = group.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "seed-group"}, {}}});
    auto append = std::find_if(write.messages.begin(), write.messages.end(), [](const auto& message) {
        return message.message.type == RaftMessageType::APPEND_ENTRIES;
    });
    ASSERT_NE(append, write.messages.end());
    auto committed = group.on_append_response(append->message.target.replica_id, append->message.append_param,
                                              AppendEntriesResult{append->message.append_param.term, true, 2});
    consume_client_replies(committed.replies);
    auto read = group.submit_read("k", [&](const Status& status, Value) {
        ++calls;
        EXPECT_EQ(status.code(), StatusCode::NOT_LEADER);
    });
    const uint64_t id = read.result;
    ASSERT_NE(id, 0U);
    EXPECT_TRUE(read.output.replies.empty());
    auto heartbeat = std::move(read.output.messages.front().message);
    auto cancelled = group.cancel_read(id, Status::NOT_LEADER("timeout"));
    EXPECT_EQ(calls, 0);
    ASSERT_EQ(cancelled.replies.size(), 1U);
    consume_client_replies(cancelled.replies);
    auto late = group.on_append_response(heartbeat.target.replica_id, heartbeat.append_param,
                                         AppendEntriesResult{heartbeat.append_param.term, true, 2});
    auto twice = group.cancel_read(id, Status::NOT_LEADER("timeout"));
    EXPECT_TRUE(late.replies.empty());
    EXPECT_TRUE(twice.replies.empty());
    EXPECT_EQ(group.pending_read_count(), 0U);
    EXPECT_EQ(calls, 1);
}

TEST_F(ReplicaCoreTest, AppliedReadFenceAndReadFailureDoNotLoseExtractedTargets) {
    auto param = make_param_();
    param.members.resize(1);
    Replica replica(param);
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);
    auto engine = std::make_unique<FailingEngine>();
    auto* injected = engine.get();
    ReplicaTestPeer::use_engine(replica, std::move(engine));
    std::vector<StatusCode> statuses;
    auto target = [&](const Status& status, Value) { statuses.push_back(status.code()); };
    const LogIndex fence = replica.summary().last_applied + 1;
    ReplicaTestPeer::track_ready_read(replica, "a", target, fence);
    ReplicaTestPeer::track_ready_read(replica, "b", target, fence);
    ReplicaTestPeer::track_ready_read(replica, "c", target, fence);
    auto waiting = replica.on_tick();
    EXPECT_TRUE(waiting.replies.empty());
    EXPECT_EQ(replica.pending_read_count(), 3U);
    injected->fail_read = true;
    auto output = replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "fence"}, {}}});
    EXPECT_TRUE(output.summary.faulted);
    EXPECT_EQ(output.summary.last_applied, fence);
    ASSERT_EQ(output.replies.size(), 3U);
    EXPECT_TRUE(statuses.empty());
    consume_client_replies(output.replies);
    EXPECT_EQ(statuses, (std::vector<StatusCode>{StatusCode::ERROR, StatusCode::IS_FAULTED, StatusCode::IS_FAULTED}));
    EXPECT_EQ(replica.pending_read_count(), 0U);
}

TEST_F(ReplicaCoreTest, AppliedReplySurvivesLaterApplyFailureInSameTurn) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);
    auto engine = std::make_unique<FailingEngine>();
    engine->fail_write = true;
    ReplicaTestPeer::use_engine(replica, std::move(engine));
    std::vector<StatusCode> statuses;
    auto callback = [&](const Status& status) { statuses.push_back(status.code()); };
    auto proposal =
            replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "good", "v", "good"}, callback},
                                   WriteRequest{WriteProposal{WriteOpType::PUT, "fail", "v", "fail"}, callback}});
    ASSERT_FALSE(proposal.messages.empty());
    const auto& sent = proposal.messages.front().message;
    auto output = replica.on_append_response(sent.target.replica_id, sent.append_param,
                                             AppendEntriesResult{sent.append_param.term, true, 3});
    EXPECT_TRUE(output.summary.faulted);
    EXPECT_TRUE(output.messages.empty());
    ASSERT_EQ(output.replies.size(), 2U);
    EXPECT_TRUE(statuses.empty());
    consume_client_replies(output.replies);
    EXPECT_EQ(statuses, (std::vector<StatusCode>{StatusCode::OK, StatusCode::IS_FAULTED}));
    EXPECT_EQ(replica.summary().last_applied, 2);
}

TEST_F(ReplicaCoreTest, NoSnapshotAndValidEmptySnapshotRemainDifferent) {
    auto param = make_param_();
    ReplicaStore store(param.runtime.data_dir, param.replica_id);
    ASSERT_TRUE(store.init().ok());
    ReplicaStore::RecoverResult missing;
    ASSERT_TRUE(store.recover(missing).ok());
    EXPECT_FALSE(missing.snapshot);
    SnapshotData snapshot;
    snapshot.header = SnapshotHeader{5, 2, {}};
    ASSERT_TRUE(store.write_snapshot_candidate(snapshot).ok());
    bool published = false;
    ASSERT_TRUE(store.publish_local_snapshot(5, {}, published).ok());
    ASSERT_TRUE(published);
    ReplicaStore::RecoverResult empty;
    ASSERT_TRUE(store.recover(empty).ok());
    ASSERT_TRUE(empty.snapshot);
    EXPECT_EQ(empty.snapshot->header.apply_index, 5);
    EXPECT_TRUE(empty.snapshot->kvs.empty());
    EXPECT_TRUE(empty.snapshot->request_records.empty());
}

TEST_F(ReplicaCoreTest, FollowerRejectsReadAndWriteUsingReturnedReplyTargets) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    std::vector<StatusCode> statuses;
    auto write =
            replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "follower"},
                                                [&](const Status& status) { statuses.push_back(status.code()); }}});
    auto read = replica.submit_read("k", [&](const Status& status, Value) { statuses.push_back(status.code()); });
    EXPECT_TRUE(statuses.empty());
    EXPECT_EQ(read.result, K_INVALID_READ_ID);
    consume_client_replies(write.replies);
    consume_client_replies(read.output.replies);
    EXPECT_EQ(statuses, (std::vector<StatusCode>{StatusCode::NOT_LEADER, StatusCode::NOT_LEADER}));
    EXPECT_EQ(replica.pending_write_count(), 0U);
    EXPECT_EQ(replica.pending_read_count(), 0U);
}

TEST_F(ReplicaCoreTest, AppendPersistenceFailureCannotReturnSuccessfulAck) {
    const auto param = make_param_();
    Replica replica(param);
    ASSERT_TRUE(replica.open().ok());
    AppendEntriesResult first;
    const ReplicaID leader = param.members[1].replica_id;
    auto initial = replica.handle_append_entries(
            AppendEntriesParam{leader, param.replica_id, 1, {LogEntry{1, 1, WriteOpType::PUT, "old", "v"}}, 0, 0, 0},
            first);
    ASSERT_TRUE(initial.result.ok());
    ASSERT_TRUE(first.success);
    const auto dir = adviskv::replica_dir(dir_, param.replica_id);
    ASSERT_TRUE(std::filesystem::create_directory(adviskv::atomic_replace_temp_path(adviskv::wal_file(dir))));
    AppendEntriesResult result;
    auto failed = replica.handle_append_entries(
            AppendEntriesParam{leader, param.replica_id, 2, {LogEntry{2, 1, WriteOpType::PUT, "new", "v"}}, 0, 0, 0},
            result);
    EXPECT_TRUE(failed.result.fail());
    EXPECT_FALSE(result.success);
    EXPECT_TRUE(failed.output.summary.faulted);
    EXPECT_TRUE(failed.output.messages.empty());
}

TEST_F(ReplicaCoreTest, WriteCanCommitAfterCallerTimeoutWithoutSecondDelivery) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);
    auto completion = std::make_shared<Completion<void>>();
    CompleteStatus delivered = CompleteStatus::Delivered;
    auto proposal = replica.submit_writes({WriteRequest{
            WriteProposal{WriteOpType::PUT, "k", "v", "late"}, [completion, &delivered](const Status& status) {
                delivered = completion->complete(status.ok() ? CompletionResult<void>::ok()
                                                             : CompletionResult<void>::fail(status));
            }}});
    auto timed_out = completion->wait_for(Milliseconds{0}, Status::NOT_YET_COMMIT("timeout"));
    EXPECT_EQ(timed_out.status.code(), StatusCode::NOT_YET_COMMIT);
    const auto& sent = proposal.messages.front().message;
    auto committed = replica.on_append_response(sent.target.replica_id, sent.append_param,
                                                AppendEntriesResult{sent.append_param.term, true, 2});
    ASSERT_EQ(committed.replies.size(), 1U);
    consume_client_replies(committed.replies);
    EXPECT_EQ(delivered, CompleteStatus::TimedOut);
    EXPECT_EQ(replica.summary().last_applied, 2);
}

TEST_F(ReplicaCoreTest, ShutdownDrainsReadAndWriteTargetsOnlyOnce) {
    Replica replica(make_param_());
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);
    auto seed = replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "seed"}, {}}});
    const auto& sent = seed.messages.front().message;
    auto committed = replica.on_append_response(sent.target.replica_id, sent.append_param,
                                                AppendEntriesResult{sent.append_param.term, true, 2});
    consume_client_replies(committed.replies);
    std::vector<StatusCode> statuses;
    auto write =
            replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "pending", "v", "pending"},
                                                [&](const Status& status) { statuses.push_back(status.code()); }}});
    auto read = replica.submit_read("k", [&](const Status& status, Value) { statuses.push_back(status.code()); });
    EXPECT_TRUE(write.replies.empty());
    EXPECT_TRUE(read.output.replies.empty());
    auto closed = replica.fail_all_pending(Status::ERROR("stopped"));
    EXPECT_TRUE(statuses.empty());
    ASSERT_EQ(closed.replies.size(), 2U);
    consume_client_replies(closed.replies);
    EXPECT_EQ(statuses, (std::vector<StatusCode>{StatusCode::ERROR, StatusCode::ERROR}));
    EXPECT_TRUE(replica.fail_all_pending(Status::ERROR("stopped")).replies.empty());
}

TEST_F(ReplicaCoreTest, OutputSummaryIsFinalForEarlyReturnsAndIndependentOfLaterTurns) {
    auto param = make_param_();
    param.members.resize(1);
    Replica replica(param);
    ASSERT_TRUE(replica.open().ok());
    elect_leader_(replica);

    auto before = replica.on_tick();
    ASSERT_EQ(before.summary.role, ReplicaRole::LEADER);
    ASSERT_EQ(before.summary.last_applied, 1);
    auto written =
            replica.submit_writes({WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "summary-request"}, {}}});
    ASSERT_EQ(written.summary.last_applied, 2);
    EXPECT_TRUE(written.summary == replica.summary());
    EXPECT_EQ(before.summary.last_applied, 1);

    int replies = 0;
    auto duplicate = replica.submit_writes(
            {WriteRequest{WriteProposal{WriteOpType::PUT, "k", "v", "summary-request"}, [&](const Status& status) {
                              EXPECT_TRUE(status.ok());
                              ++replies;
                          }}});
    EXPECT_TRUE(duplicate.summary == written.summary);
    EXPECT_EQ(replies, 0);
    consume_client_replies(duplicate.replies);
    EXPECT_EQ(replies, 1);

    auto invalid = replica.submit_writes(
            {WriteRequest{WriteProposal{WriteOpType::PUT, "k", "bad", {}}, [&](const Status& status) {
                              EXPECT_EQ(status.code(), StatusCode::INVALID_ARGUMENT);
                              ++replies;
                          }}});
    EXPECT_TRUE(invalid.summary == written.summary);
    consume_client_replies(invalid.replies);
    EXPECT_EQ(replies, 2);
    auto empty = replica.submit_writes({});
    EXPECT_TRUE(empty.summary == written.summary);
    EXPECT_TRUE(empty.replies.empty());
    auto cancelled = replica.cancel_read(0, Status::NOT_LEADER("not registered"));
    EXPECT_TRUE(cancelled.summary == written.summary);
    EXPECT_TRUE(cancelled.replies.empty());

    auto read = replica.submit_read("k", [&](const Status& status, Value value) {
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(value, "v");
        ++replies;
    });
    EXPECT_NE(read.result, K_INVALID_READ_ID);
    EXPECT_TRUE(read.output.summary == written.summary);
    consume_client_replies(read.output.replies);
    EXPECT_EQ(replies, 3);
}

TEST_F(ReplicaCoreTest, FaultedEarlyReturnsKeepStatusAndFinalSummary) {
    const auto param = make_param_();
    Replica replica(param);
    ASSERT_TRUE(replica.open().ok());
    const Status failure = Status::ERROR("snapshot worker failed");
    auto faulted = replica.on_local_snapshot_done(4, 1, failure);
    ASSERT_TRUE(faulted.summary.faulted);
    EXPECT_TRUE(faulted.summary == replica.summary());
    const ReplicaSummary expected = faulted.summary;

    auto tick = replica.on_tick();
    EXPECT_TRUE(tick.summary == expected);
    EXPECT_TRUE(tick.messages.empty());
    auto read = replica.submit_read("k", {});
    EXPECT_EQ(read.result, K_INVALID_READ_ID);
    EXPECT_TRUE(read.output.summary == expected);
    auto add = replica.add_member(param.members[1]);
    EXPECT_EQ(add.result.code(), StatusCode::IS_FAULTED);
    EXPECT_TRUE(add.output.summary == expected);
    auto remove = replica.remove_member(param.members[1].replica_id);
    EXPECT_EQ(remove.result.code(), StatusCode::IS_FAULTED);
    EXPECT_TRUE(remove.output.summary == expected);
    auto snapshot = replica.on_local_snapshot_done(4, 1, Status::OK());
    EXPECT_TRUE(snapshot.summary == expected);
    EXPECT_TRUE(replica.fail_all_pending(Status::ERROR("shutdown")).summary == expected);

    AppendEntriesResult response;
    auto append = replica.handle_append_entries(
            AppendEntriesParam{param.members[1].replica_id, param.replica_id, 10, {}, 0, 0, 0}, response);
    EXPECT_EQ(append.result.code(), StatusCode::IS_FAULTED);
    EXPECT_FALSE(response.success);
    EXPECT_EQ(response.term, expected.current_term);
    EXPECT_TRUE(append.output.summary == expected);
    InstallSnapshotResult installed;
    auto install = replica.handle_install_snapshot(
            InstallSnapshotParam{param.members[1].replica_id, param.replica_id, 10, 4, 1, 0, {}, true}, installed);
    EXPECT_EQ(install.result.code(), StatusCode::IS_FAULTED);
    EXPECT_EQ(installed.status.code(), StatusCode::IS_FAULTED);
    EXPECT_EQ(installed.snapshot_watermark, 0);
    EXPECT_TRUE(install.output.summary == expected);
}

}  // namespace
}  // namespace adviskv::storage
