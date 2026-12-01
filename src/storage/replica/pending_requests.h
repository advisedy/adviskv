#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <unordered_map>
#include <vector>

#include "common/constants.h"
#include "common/model/model.h"
#include "storage/model/model.h"
#include "storage/model/param.h"

namespace adviskv::storage {

class PendingRequests {
public:
    struct ReadyRead {
        ReadID read_id{K_INVALID_READ_ID};
        Key key;
        ReadCallback callback;
    };

    void track_write(LogIndex index, WriteCallback callback);
    WriteCallback take_write(LogIndex index);
    std::vector<WriteCallback> take_all_writes();

    ReadID allocate_read_id();
    void track_read(ReadID read_id, const Key& key, ReadCallback callback);
    void confirm_reads(const std::vector<ConfirmedRead>& confirmed);
    ReadCallback take_read(ReadID read_id);
    std::vector<ReadCallback> take_unconfirmed_reads(const std::vector<ReadID>& ids);
    std::vector<ReadyRead> take_ready_reads(LogIndex last_applied);
    std::vector<ReadCallback> take_all_reads();

    size_t pending_write_count() const { return writes_by_index_.size(); }
    size_t pending_read_count() const { return unconfirmed_reads_.size() + ready_reads_.size(); }

private:
    struct PendingRead {
        Key key;
        ReadCallback callback;
    };
    std::unordered_map<LogIndex, WriteCallback> writes_by_index_;
    ReadID next_read_id_{1};
    std::unordered_map<ReadID, PendingRead> unconfirmed_reads_;
    std::multimap<LogIndex, ReadyRead> ready_reads_;
};

}
