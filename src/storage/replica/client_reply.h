#pragma once

#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/define.h"
#include "storage/model/param.h"

namespace adviskv::storage {

struct WriteReply {
    WriteCallback target;
    Status status;

    WriteReply(WriteCallback callback, const Status& result) : target(std::move(callback)), status(result) {}
    DISALLOW_COPY_AND_ASSIGN(WriteReply)
    ALLOW_MOVE_AND_ASSIGN(WriteReply)
};

struct ReadReply {
    ReadCallback target;
    Status status;
    Value value;

    ReadReply(ReadCallback callback, const Status& result, Value data = {})
            : target(std::move(callback)), status(result), value(std::move(data)) {}
    DISALLOW_COPY_AND_ASSIGN(ReadReply)
    ALLOW_MOVE_AND_ASSIGN(ReadReply)
};

using ClientReply = std::variant<WriteReply, ReadReply>;

inline void consume_client_replies(std::vector<ClientReply>& replies) {
    for (auto& reply : replies) {
        std::visit(
                [](auto& item) {
                    auto target = std::move(item.target);
                    if (!target) return;
                    if constexpr (std::is_same_v<std::decay_t<decltype(item)>, WriteReply>) {
                        target(item.status);
                    } else {
                        target(item.status, std::move(item.value));
                    }
                },
                reply);
    }
    replies.clear();
}

}
