#pragma once

#include <cstdint>

#include <fmt/format.h>

#include "common/model/model.h"
#include "common/optional.h"
#include "common/status.h"
#include "storage/model/model.h"

namespace adviskv::storage {

class SnapshotRecvSession {
public:
    Status validate_or_begin(const InstallSnapshotParam& param) {
        if (param.offset == 0) {
            session_ = State{param.from_replica_id, param.term, param.snapshot_index, 0};
            return Status::OK();
        }
        if (session_.is_empty()) {
            return Status::ERROR(fmt::format(
                    "[SnapshotRecvSession] replica:{} received snapshot chunk without session, from:{}, "
                    "snapshot_index:{}, snapshot_term:{}, offset:{}",
                    param.to_replica_id.to_string(), param.from_replica_id.to_string(), param.snapshot_index,
                    param.snapshot_term, param.offset));
        }
        const State& s = session_.value();
        if (s.from_replica_id != param.from_replica_id || s.term != param.term ||
            s.snapshot_index != param.snapshot_index) {
            return Status::ERROR(fmt::format(
                    "[SnapshotRecvSession] replica:{} received snapshot chunk from different session, "
                    "chunk:[from:{}, term:{}, snapshot_index:{}], session:[from:{}, term:{}, snapshot_index:{}]",
                    param.to_replica_id.to_string(), param.from_replica_id.to_string(), param.term,
                    param.snapshot_index, s.from_replica_id.to_string(), s.term, s.snapshot_index));
        }
        if (s.next_offset != param.offset) {
            return Status::ERROR(fmt::format(
                    "[SnapshotRecvSession] replica:{} received snapshot chunk with unexpected offset, "
                    "from:{}, snapshot_index:{}, expected_offset:{}, actual_offset:{}",
                    param.to_replica_id.to_string(), param.from_replica_id.to_string(), param.snapshot_index,
                    s.next_offset, param.offset));
        }
        return Status::OK();
    }

    void advance(uint64_t bytes) {
        if (session_.has_value()) {
            session_->next_offset += bytes;
        }
    }

    void reset() { session_.reset(); }

    bool active() const { return session_.has_value(); }

private:
    struct State {
        ReplicaID from_replica_id;
        Term term{0};
        LogIndex snapshot_index{0};
        uint64_t next_offset{0};
    };

    Optional<State> session_;
};

}  // namespace adviskv::storage
