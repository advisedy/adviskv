#pragma once

#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/define.h"
#include "storage/model/param.h"

namespace adviskv::storage {

struct WriteReply {
    // Slot 拿到后会调用，把写的结果放到 Slot 的 Completion。
    WriteCallback cb;

    // 写请求的结果
    Status status;

    WriteReply(WriteCallback callback, const Status& result) : cb(std::move(callback)), status(result) {}
    DISALLOW_COPY_AND_ASSIGN(WriteReply)
    ALLOW_MOVE_AND_ASSIGN(WriteReply)
};

struct ReadReply {
    // Slot 拿到后调用，把读的结果放到 Slot 的 Completion。
    ReadCallback cb;

    // 读请求的结果
    Status status;
    Value value;

    ReadReply(ReadCallback callback, const Status& result, Value data = {})
            : cb(std::move(callback)), status(result), value(std::move(data)) {}
    DISALLOW_COPY_AND_ASSIGN(ReadReply)
    ALLOW_MOVE_AND_ASSIGN(ReadReply)
};

using ClientReply = std::variant<WriteReply, ReadReply>;

// Replica 只管攒，Slot 拿到输出后调这里。
inline void consume_client_replies(std::vector<ClientReply>& replies) {
    for (auto& reply : replies) {
        std::visit(
                [](auto& item) {
                    auto cb = std::move(item.cb);
                    if (!cb) return;
                    if constexpr (std::is_same_v<std::decay_t<decltype(item)>, WriteReply>) {
                        cb(item.status);
                    } else {
                        cb(item.status, std::move(item.value));
                    }
                },
                reply);
    }
    replies.clear();
}

}
