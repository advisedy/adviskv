#include "storage/replica/replica_manager.h"

#include <filesystem>
#include <utility>

#include "common/constants.h"
#include "common/defer.h"
#include "common/metrics/metrics.h"
#include "common/pause_point.h"

namespace adviskv::storage {

ReplicaManager::Slot::Slot(const ReplicaInitParam& param, std::shared_ptr<StorageEnv> shared_env)
        : id(param.replica_id),
          env(std::move(shared_env)),
          replica(param),
          executor(env->replica_pool(),
                   [this](std::vector<WriteRequest> batch) { deliver_(replica.submit_writes(std::move(batch))); }) {}

ReplicaManager::Slot::~Slot() { shutdown(); }

Status ReplicaManager::Slot::open() {
    Status status = replica.open();
    state.store(status.ok() ? State::RUNNING : State::FAULTED);
    publish_(replica.summary());
    if (status.ok()) executor.start();
    return status;
}

Status ReplicaManager::Slot::closed_status_() const {
    return state.load() == State::FAULTED ? Status::IS_FAULTED("replica is faulted")
                                          : Status::ERROR("replica is stopped");
}

Status ReplicaManager::Slot::ensure_running_() const {
    return state.load() == State::RUNNING ? Status::OK() : closed_status_();
}

Status ReplicaManager::Slot::ensure_serving_() const {
    RETURN_IF_INVALID_STATUS(ensure_running_())
    return view.load()->is_recovering ? Status::IS_RECOVERING("replica is recovering") : Status::OK();
}

void ReplicaManager::Slot::publish_(const ReplicaSummary& summary) {
    auto next = std::make_shared<ReplicaView>();
    static_cast<ReplicaSummary&>(*next) = summary;
    next->replica_id = id;
    next->shard_id = id.get_shard_id();
    switch (state.load()) {
        case State::INITIALIZING:
            next->status = ReplicaStatus::INITIALIZING;
            break;
        case State::RUNNING:
            next->status = summary.is_recovering ? ReplicaStatus::RECOVERING : ReplicaStatus::READY;
            break;
        case State::STOPPED:
        case State::FAULTED:
            next->status = ReplicaStatus::FAULTED;
            break;
    }
    view.publish(std::move(next));
}

bool ReplicaManager::Slot::post_(std::function<ReplicaOutput(Replica&)> action) {
    auto self = shared_from_this();
    return executor.post_task([self, action = std::move(action)]() { self->deliver_(action(self->replica)); });
}

Status ReplicaManager::Slot::run_and_wait_(const std::function<ReplicaOutputWith<Status>(Replica&)>& action) {
    RETURN_IF_INVALID_STATUS(ensure_running_())
    auto completion = std::make_shared<Completion<void>>();
    auto self = shared_from_this();
    if (!executor.post_task(
                [self, completion, action]() {
                    auto turn = action(self->replica);
                    Status status = turn.result;
                    self->deliver_(std::move(turn.output));
                    completion->complete(status.ok() ? CompletionResult<void>::ok()
                                                     : CompletionResult<void>::fail(status));
                },
                [completion](const Status& status) { completion->fail(status); }))
        return closed_status_();
    return completion->wait().status;
}

void ReplicaManager::Slot::deliver_(ReplicaOutput output) {
    if (output.summary.faulted) {
        State running = State::RUNNING;
        state.compare_exchange_strong(running, State::FAULTED);
        executor.close(Status::IS_FAULTED("replica is faulted"));
    }
    publish_(output.summary);
    if (state.load() == State::RUNNING) {
        for (auto& message : output.messages)
            send_(std::move(message));
        if (output.snapshot) write_snapshot_(std::move(*output.snapshot));
    }
    consume_client_replies(output.replies);
}

void ReplicaManager::Slot::begin_io_() {
    std::lock_guard lock(io_mutex);
    ++inflight_io;
}

void ReplicaManager::Slot::end_io_() {
    std::lock_guard lock(io_mutex);
    if (--inflight_io == 0) io_cv.notify_all();
}

void ReplicaManager::Slot::send_(OutboundRaftMessage outbound) {
    auto self = shared_from_this();
    const RaftMessage& message = outbound.message;
    const ReplicaID from = message.target.replica_id;
    begin_io_();
    switch (message.type) {
        case RaftMessageType::REQUEST_VOTE:
            env->raft_transport().send_request_vote(
                    message.target, message.vote_param,
                    [self, from](const Status& status, const RequestVoteResult& result) {
                        auto done = Defer([&]() { self->end_io_(); });
                        if (status.ok())
                            self->post_([from, result](Replica& replica) {
                                return replica.on_vote_response(from, result);
                            });
                    });
            break;
        case RaftMessageType::PRE_VOTE:
            env->raft_transport().send_pre_vote(message.target, message.pre_vote_param,
                                                [self, from](const Status& status, const PreVoteResult& result) {
                                                    auto done = Defer([&]() { self->end_io_(); });
                                                    if (status.ok())
                                                        self->post_([from, result](Replica& replica) {
                                                            return replica.on_pre_vote_response(from, result);
                                                        });
                                                });
            break;
        case RaftMessageType::APPEND_ENTRIES:
            env->raft_transport().send_append_entries(
                    message.target, message.append_param,
                    [self, from, sent = message.append_param](const Status& status, const AppendEntriesResult& result) {
                        auto done = Defer([&]() { self->end_io_(); });
                        self->post_([from, sent, status, result](Replica& replica) {
                            if (status.ok())
                                return replica.on_append_response(from, sent, result);
                            else
                                return replica.on_append_send_failed(from, sent, status);
                        });
                    });
            break;
        case RaftMessageType::INSTALL_SNAPSHOT:
            env->raft_transport().send_install_snapshot(
                    message.target, message.snapshot_param, std::move(outbound.snapshot),
                    [self, from, sent = message.snapshot_param](const Status& status,
                                                                const InstallSnapshotResult& result) {
                        auto done = Defer([&]() { self->end_io_(); });
                        self->post_([from, sent, status, result](Replica& replica) {
                            if (status.ok())
                                return replica.on_snapshot_response(from, sent, result);
                            else
                                return replica.on_snapshot_send_failed(from, sent, status);
                        });
                    });
            break;
    }
}

void ReplicaManager::Slot::write_snapshot_(SnapshotWriteTask task) {
    auto self = shared_from_this();
    const LogIndex index = task.index;
    const Term term = task.term;
    begin_io_();
    if (!env->snapshot_io_pool().submit([self, task = std::move(task)]() {
            auto done = Defer([&]() { self->end_io_(); });
            Status status = task.write();
            if (status.ok()) testhook::pause_point("snapshot_worker.candidate_written");
            self->post_([index = task.index, term = task.term, status](Replica& replica) {
                return replica.on_local_snapshot_done(index, term, status);
            });
        })) {
        end_io_();
        post_([index, term](Replica& replica) {
            return replica.on_local_snapshot_done(index, term, Status::ERROR("snapshot io pool is not running"));
        });
    }
}

void ReplicaManager::Slot::stop_accepting() {
    State current = state.load();
    while (current == State::RUNNING && !state.compare_exchange_weak(current, State::STOPPED)) {
    }
    executor.close(closed_status_());
}

void ReplicaManager::Slot::shutdown() {
    std::lock_guard shutdown_lock(shutdown_mutex);
    stop_accepting();
    executor.close_and_wait(closed_status_());
    deliver_(replica.fail_all_pending(closed_status_()));
    std::unique_lock lock(io_mutex);
    io_cv.wait(lock, [this]() { return inflight_io == 0; });
}

ReplicaView ReplicaManager::Slot::get_view() const { return *view.load(); }

Status ReplicaManager::Slot::submit_write(WriteProposal proposal) {
    RETURN_IF_INVALID_STATUS(ensure_serving_())
    auto completion = std::make_shared<Completion<void>>();
    WriteRequest request;
    request.proposal = std::move(proposal);
    request.callback = [completion](const Status& status) {
        auto delivered =
                completion->complete(status.ok() ? CompletionResult<void>::ok() : CompletionResult<void>::fail(status));
        if (delivered == CompleteStatus::TimedOut && status.ok())
            ADVISKV_METRICS_COUNTER("storage_replica_request_commit_after_timeout");
    };
    if (!executor.post_write(std::move(request))) return closed_status_();
    return completion
            ->wait_for(Milliseconds{K_REPLICA_PROPOSAL_COMMIT_TIMEOUT_MS},
                       Status::NOT_YET_COMMIT("proposal is not committed before timeout"))
            .status;
}

Status ReplicaManager::Slot::get(const GetParam& param, Value& value) {
    RETURN_IF_INVALID_STATUS(ensure_serving_())
    auto completion = std::make_shared<Completion<Value>>();
    auto read_id = std::make_shared<std::atomic<ReadID>>(K_INVALID_READ_ID);
    auto settled = std::make_shared<std::atomic<bool>>(false);
    auto self = shared_from_this();
    if (!executor.post_task(
                [self, completion, read_id, settled, key = Key(param.key)]() {
                    testhook::pause_point("replica_slot.read_before_start");
                    if (!completion->needs_result()) return;
                    auto turn =
                            self->replica.submit_read(key, [completion, settled](const Status& status, Value value) {
                                settled->store(true, std::memory_order_release);
                                completion->complete(status.ok() ? CompletionResult<Value>::ok(std::move(value))
                                                                 : CompletionResult<Value>::fail(status));
                            });
                    read_id->store(turn.result, std::memory_order_release);
                    testhook::pause_point("replica_slot.read_registered");
                    self->deliver_(std::move(turn.output));
                    if (!settled->load(std::memory_order_acquire) && !completion->needs_result() &&
                        turn.result != K_INVALID_READ_ID)
                        self->deliver_(self->replica.cancel_read(turn.result, Status::NOT_LEADER("read timed out")));
                },
                [completion](const Status& status) { completion->fail(status); }))
        return closed_status_();
    auto result = completion->wait_for(Milliseconds{K_REPLICA_READ_TIMEOUT_MS},
                                       Status::NOT_LEADER("read index quorum not reached before timeout"));
    if (result.status.fail()) {
        const ReadID id = read_id->load(std::memory_order_acquire);
        if (id != K_INVALID_READ_ID && !settled->load(std::memory_order_acquire))
            post_([id](Replica& replica) { return replica.cancel_read(id, Status::NOT_LEADER("read timed out")); });
        return result.status;
    }
    value = std::move(*result.value);
    return Status::OK();
}

void ReplicaManager::Slot::tick() {
    post_([](Replica& replica) { return replica.on_tick(); });
}

Status ReplicaManager::Slot::handle_request_vote(const RequestVoteParam& param, RequestVoteResult& result) {
    return run_and_wait_([param, &result](Replica& replica) { return replica.handle_request_vote(param, result); });
}

Status ReplicaManager::Slot::handle_pre_vote(const PreVoteParam& param, PreVoteResult& result) {
    return run_and_wait_([param, &result](Replica& replica) { return replica.handle_pre_vote(param, result); });
}

Status ReplicaManager::Slot::handle_append_entries(const AppendEntriesParam& param, AppendEntriesResult& result) {
    return run_and_wait_([param, &result](Replica& replica) { return replica.handle_append_entries(param, result); });
}

Status ReplicaManager::Slot::handle_install_snapshot(const InstallSnapshotParam& param, InstallSnapshotResult& result) {
    return run_and_wait_([param, &result](Replica& replica) { return replica.handle_install_snapshot(param, result); });
}

Status ReplicaManager::Slot::add_member(const PeerMember& member) {
    RETURN_IF_INVALID_STATUS(ensure_serving_())
    return run_and_wait_([member](Replica& replica) { return replica.add_member(member); });
}

Status ReplicaManager::Slot::remove_member(const ReplicaID& member) {
    RETURN_IF_INVALID_STATUS(ensure_serving_())
    return run_and_wait_([member](Replica& replica) { return replica.remove_member(member); });
}

ReplicaManager::ReplicaManager(const ReplicaRuntimeOptions& runtime)
        : env_(std::make_shared<StorageEnv>(
                  StorageEnvOptions{K_STORAGE_REPLICA_WORKER_COUNT, K_STORAGE_SNAPSHOT_IO_WORKER_COUNT,
                                    K_STORAGE_RAFT_RPC_WORKER_COUNT, runtime.raft_rpc_timeout_ms})),
          runtime_options_(runtime),
          meta_persist_(runtime.data_dir) {}

ReplicaManager::ReplicaManager(const std::string& dir, int32_t timeout)
        : ReplicaManager(ReplicaRuntimeOptions{dir, timeout}) {}

ReplicaManager::~ReplicaManager() {
    if (raft_tick_task_) raft_tick_task_->stop();
    for (const auto& entry : replica_map_)
        entry.second->shutdown();
    env_->stop();
}

std::shared_ptr<ReplicaManager::Slot> ReplicaManager::find_slot_(const ReplicaID& id) const {
    std::shared_lock lock(mutex_);
    auto it = replica_map_.find(id);
    return it == replica_map_.end() ? nullptr : it->second;
}

Optional<ReplicaView> ReplicaManager::get_replica_view(const ReplicaID& id) const {
    auto slot = find_slot_(id);
    if (!slot) return std::nullopt;
    return slot->get_view();
}

Optional<ReplicaView> ReplicaManager::get_replica_view_by_shard(const ShardID& shard) const {
    std::shared_lock lock(mutex_);
    auto it = shard_primary_index_.find(shard);
    if (it == shard_primary_index_.end()) return std::nullopt;
    return replica_map_.at(it->second)->get_view();
}

std::vector<ReplicaView> ReplicaManager::list_replica_views() const {
    std::shared_lock lock(mutex_);
    std::vector<ReplicaView> views;
    views.reserve(replica_map_.size());
    for (const auto& item : replica_map_)
        views.push_back(item.second->get_view());
    return views;
}

Status ReplicaManager::handle_request_vote(const ReplicaID& id, const RequestVoteParam& param,
                                           RequestVoteResult& result) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->handle_request_vote(param, result);
}

Status ReplicaManager::handle_pre_vote(const ReplicaID& id, const PreVoteParam& param, PreVoteResult& result) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->handle_pre_vote(param, result);
}

Status ReplicaManager::handle_append_entries(const ReplicaID& id, const AppendEntriesParam& param,
                                             AppendEntriesResult& result) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->handle_append_entries(param, result);
}

Status ReplicaManager::handle_install_snapshot(const ReplicaID& id, const InstallSnapshotParam& param,
                                               InstallSnapshotResult& result) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->handle_install_snapshot(param, result);
}

Status ReplicaManager::add_member(const ReplicaID& id, const PeerMember& member) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->add_member(member);
}

Status ReplicaManager::remove_member(const ReplicaID& id, const ReplicaID& member) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->remove_member(member);
}

Status ReplicaManager::put(const ReplicaID& id, const PutParam& param) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->submit_write(WriteProposal{WriteOpType::PUT, param.key, param.value, param.request_id});
}

Status ReplicaManager::del(const ReplicaID& id, const DelParam& param) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->submit_write(WriteProposal{WriteOpType::DEL, param.key, {}, param.request_id});
}

Status ReplicaManager::get(const ReplicaID& id, const GetParam& param, Value& value) {
    auto slot = find_slot_(id);
    if (!slot) return Status::REPLICA_NOT_FOUND("replica not found");
    return slot->get(param, value);
}

Status ReplicaManager::add_replica(const ReplicaInitParam& param) {
    const auto filled = fill_param_runtime_(param);
    std::unique_lock lock(mutex_);
    if (deleting_replicas_.count(param.replica_id) || deleting_shards_.count(param.replica_id.get_shard_id()))
        return Status::RETRY_ERROR("replica is being deleted");
    if (replica_map_.count(param.replica_id)) return Status::OK();
    const ShardID shard = param.replica_id.get_shard_id();
    if (shard_primary_index_.count(shard)) return Status::ALREADY_EXIST("shard already exists on current node");
    auto slot = std::make_shared<Slot>(filled, env_);
    RETURN_IF_INVALID_STATUS(slot->open())
    ReplicaMetaPayload payload;
    payload.init_param = filled;
    RETURN_IF_INVALID_STATUS(meta_persist_.save_replica_meta(payload))
    replica_map_.emplace(param.replica_id, std::move(slot));
    shard_primary_index_.emplace(shard, param.replica_id);
    return Status::OK();
}

Status ReplicaManager::delete_replica(const ReplicaID& id) {
    std::shared_ptr<Slot> slot;
    {
        std::unique_lock lock(mutex_);
        if (deleting_replicas_.count(id)) return Status::RETRY_ERROR("replica deletion is in progress");
        deleting_replicas_.insert(id);
        deleting_shards_.insert(id.get_shard_id());
        auto it = replica_map_.find(id);
        if (it != replica_map_.end()) {
            slot = it->second;
            slot->stop_accepting();
            shard_primary_index_.erase(id.get_shard_id());
            replica_map_.erase(it);
        }
    }
    if (slot) slot->shutdown();
    Status status = meta_persist_.delete_replica_data(id);
    {
        std::unique_lock lock(mutex_);
        deleting_replicas_.erase(id);
        deleting_shards_.erase(id.get_shard_id());
    }
    return status;
}

void ReplicaManager::start_tick() {
    if (raft_tick_task_) return;
    raft_tick_task_ = std::make_unique<RaftTickTask>(this);
    raft_tick_task_->start(Milliseconds{K_RAFT_TICK_INTERVAL_MS});
}

void ReplicaManager::tick() {
    std::vector<std::shared_ptr<Slot>> slots;
    {
        std::shared_lock lock(mutex_);
        for (const auto& item : replica_map_)
            slots.push_back(item.second);
    }
    for (const auto& slot : slots)
        slot->tick();
}

void ReplicaManager::recover() {
    std::unique_lock lock(mutex_);
    std::error_code error;
    std::filesystem::create_directories(runtime_options_.data_dir, error);
    for (const auto& path : meta_persist_.scan_replica_meta_files()) {
        ReplicaMetaPayload payload;
        if (meta_persist_.load_replica_meta(path, payload).fail()) continue;
        auto param = fill_param_runtime_(payload.init_param);
        if (deleting_replicas_.count(param.replica_id) || deleting_shards_.count(param.replica_id.get_shard_id()) ||
            replica_map_.count(param.replica_id) || shard_primary_index_.count(param.replica_id.get_shard_id()))
            continue;
        auto slot = std::make_shared<Slot>(param, env_);
        if (slot->open().fail()) continue;
        replica_map_.emplace(param.replica_id, std::move(slot));
        shard_primary_index_.emplace(param.replica_id.get_shard_id(), param.replica_id);
    }
}

ReplicaInitParam ReplicaManager::fill_param_runtime_(ReplicaInitParam param) const {
    param.runtime = runtime_options_;
    return param;
}

const std::string& ReplicaManager::get_data_dir() const { return runtime_options_.data_dir; }

}  // namespace adviskv::storage
