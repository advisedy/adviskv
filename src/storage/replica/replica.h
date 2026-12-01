#pragma once

#include <functional>
#include <memory>
#include <vector>

#include "storage/persist/replica_store.h"
#include "storage/raft/core/raft_core.h"
#include "storage/raft/state_machine/kv_state_machine.h"
#include "storage/replica/client_reply.h"
#include "storage/replica/pending_requests.h"
#include "storage/replica/snapshot_recv_session.h"

namespace adviskv::storage {

struct ReplicaSummary {
    ReplicaRole role{ReplicaRole::FOLLOWER};
    Term current_term{0};
    LogIndex snapshot_index{0};
    Term snapshot_term{0};
    LogIndex commit_index{0};
    LogIndex last_applied{0};
    bool is_recovering{false};
    bool faulted{false};
    std::vector<RaftMember> members;
    bool operator==(const ReplicaSummary& other) const {
        return role == other.role && current_term == other.current_term && snapshot_index == other.snapshot_index &&
               snapshot_term == other.snapshot_term && commit_index == other.commit_index &&
               last_applied == other.last_applied && is_recovering == other.is_recovering && faulted == other.faulted &&
               members == other.members;
    }
};

struct OutboundRaftMessage {
    RaftMessage message;
    std::unique_ptr<SnapshotFileReader> snapshot;
};

struct SnapshotWriteTask {
    LogIndex index{0};
    Term term{0};
    std::function<Status()> write;
};

struct [[nodiscard]] ReplicaOutput {
    std::vector<OutboundRaftMessage> messages;
    std::vector<ClientReply> replies;
    Optional<SnapshotWriteTask> snapshot;
    ReplicaSummary summary;
};

template <typename T>
struct [[nodiscard]] ReplicaOutputWith {
    T result;
    ReplicaOutput output;
};

class ReplicaTestPeer;

class Replica {
public:
    explicit Replica(const ReplicaInitParam& param);
    Status open();
    ReplicaOutput submit_writes(std::vector<WriteRequest> requests);
    ReplicaOutputWith<ReadID> submit_read(const Key& key, ReadCallback callback);
    ReplicaOutput cancel_read(ReadID read_id, const Status& status);
    ReplicaOutputWith<Status> handle_request_vote(const RequestVoteParam& param, RequestVoteResult& result);
    ReplicaOutputWith<Status> handle_pre_vote(const PreVoteParam& param, PreVoteResult& result);
    ReplicaOutputWith<Status> handle_append_entries(const AppendEntriesParam& param, AppendEntriesResult& result);
    ReplicaOutputWith<Status> handle_install_snapshot(const InstallSnapshotParam& param, InstallSnapshotResult& result);
    ReplicaOutputWith<Status> add_member(const PeerMember& member);
    ReplicaOutputWith<Status> remove_member(const ReplicaID& replica_id);
    ReplicaOutput on_tick();
    ReplicaOutput on_vote_response(const ReplicaID& from, const RequestVoteResult& result);
    ReplicaOutput on_pre_vote_response(const ReplicaID& from, const PreVoteResult& result);
    ReplicaOutput on_append_response(const ReplicaID& from, const AppendEntriesParam& sent,
                                     const AppendEntriesResult& result);
    ReplicaOutput on_append_send_failed(const ReplicaID& from, const AppendEntriesParam& sent, const Status& status);
    ReplicaOutput on_snapshot_response(const ReplicaID& from, const InstallSnapshotParam& sent,
                                       const InstallSnapshotResult& result);
    ReplicaOutput on_snapshot_send_failed(const ReplicaID& from, const InstallSnapshotParam& sent,
                                          const Status& status);
    ReplicaOutput on_local_snapshot_done(LogIndex index, Term term, const Status& status);
    ReplicaOutput fail_all_pending(const Status& status);
    ReplicaSummary summary() const;
    bool is_faulted() const { return faulted_; }
    size_t pending_write_count() const { return pending_.pending_write_count(); }
    size_t pending_read_count() const { return pending_.pending_read_count(); }

private:
    friend class ReplicaTestPeer;
    ReplicaOutput finish_output_(ReplicaOutput output) const;
    Status step_(ReplicaOutput& output, const std::function<Status(RaftEffects&)>& action,
                 const std::function<Status()>& after_persist = {});
    void prepare_messages_(ReplicaOutput& output, std::vector<RaftMessage> messages);
    Status apply_committed_entries_(ReplicaOutput& output);
    Status apply_one_entry_(ReplicaOutput& output, const LogEntry& entry);
    Status execute_ready_reads_and_build_replies_(ReplicaOutput& output);
    void maybe_prepare_local_snapshot_(ReplicaOutput& output);
    void enter_fault_(ReplicaOutput& output, const Status& status);
    void drain_pending_(ReplicaOutput& output, const Status& status);
    void reply_(ReplicaOutput& output, WriteCallback target, const Status& status);
    void reply_(ReplicaOutput& output, ReadCallback target, const Status& status, Value value = {});

    ReplicaID replica_id_;
    RaftCore raft_core_;
    ReplicaStore store_;
    KvStateMachine state_machine_;
    int32_t snapshot_log_limit_{0};
    PendingRequests pending_;
    SnapshotRecvSession recv_session_;
    bool local_snapshot_inflight_{false};
    bool faulted_{false};
};

}  // namespace adviskv::storage
