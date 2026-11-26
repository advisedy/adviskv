#include "storage/replica/pending_requests.h"

#include <utility>

namespace adviskv::storage {

void PendingRequests::track_write(LogIndex index, WriteCallback callback) {
    if (callback) writes_by_index_[index] = std::move(callback);
}

WriteCallback PendingRequests::take_write(LogIndex index) {
    auto it = writes_by_index_.find(index);
    if (it == writes_by_index_.end()) {
        return {};
    }

    WriteCallback callback = std::move(it->second);
    writes_by_index_.erase(it);
    return callback;
}

std::vector<WriteCallback> PendingRequests::take_all_writes() {
    std::vector<WriteCallback> targets;
    targets.reserve(writes_by_index_.size());
    for (auto& item : writes_by_index_)
        targets.push_back(std::move(item.second));
    writes_by_index_.clear();
    return targets;
}

uint64_t PendingRequests::allocate_read_id() { return next_read_id_++; }

void PendingRequests::track_read(uint64_t id, const Key& key, ReadCallback callback) {
    unconfirmed_reads_.emplace(id, PendingRead{key, std::move(callback)});
}

void PendingRequests::confirm_reads(const std::vector<ConfirmedRead>& confirmed) {
    for (const auto& item : confirmed) {
        auto it = unconfirmed_reads_.find(item.read_id);
        if (it == unconfirmed_reads_.end()) {
            continue;
        }

        ReadyRead ready{item.read_id, std::move(it->second.key),
                        std::move(it->second.callback)};
        unconfirmed_reads_.erase(it);
        ready_reads_.emplace(item.read_index, std::move(ready));
    }
}

ReadCallback PendingRequests::take_read(uint64_t id) {
    auto pending = unconfirmed_reads_.find(id);
    if (pending != unconfirmed_reads_.end()) {
        auto callback = std::move(pending->second.callback);
        unconfirmed_reads_.erase(pending);
        return callback;
    }

    for (auto it = ready_reads_.begin(); it != ready_reads_.end(); ++it) {
        if (it->second.read_id != id) {
            continue;
        }

        auto callback = std::move(it->second.callback);
        ready_reads_.erase(it);
        return callback;
    }

    return {};
}

std::vector<ReadCallback> PendingRequests::take_unconfirmed_reads(
        const std::vector<uint64_t>& ids) {
    std::vector<ReadCallback> callbacks;
    for (uint64_t id : ids) {
        auto it = unconfirmed_reads_.find(id);
        if (it == unconfirmed_reads_.end()) {
            continue;
        }

        auto callback = std::move(it->second.callback);
        unconfirmed_reads_.erase(it);
        callbacks.push_back(std::move(callback));
    }
    return callbacks;
}

std::vector<PendingRequests::ReadyRead> PendingRequests::take_ready_reads(LogIndex applied) {
    std::vector<ReadyRead> ready;
    for (auto it = ready_reads_.begin(); it != ready_reads_.end() && it->first <= applied;) {
        ready.push_back(std::move(it->second));
        it = ready_reads_.erase(it);
    }
    return ready;
}

std::vector<ReadCallback> PendingRequests::take_all_reads() {
    std::vector<ReadCallback> targets;
    targets.reserve(pending_read_count());
    for (auto& item : unconfirmed_reads_)
        targets.push_back(std::move(item.second.callback));
    for (auto& item : ready_reads_)
        targets.push_back(std::move(item.second.callback));
    unconfirmed_reads_.clear();
    ready_reads_.clear();
    return targets;
}

}
