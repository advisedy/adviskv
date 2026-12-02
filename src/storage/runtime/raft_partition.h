#pragma once

#include <cstdlib>
#include <string>
#include <unordered_set>

#include "common/model/model.h"

namespace adviskv::testhook {

// 测试用 Raft 链路隔离：ADVISKV_RAFT_PARTITION 里按 "from>to" 列出要切断的
// 方向，两边的进程都要配。进程重启后重新读环境变量，所以改分区要重启服务。
// 只有编了 ADVISKV_ENABLE_CRASH_TEST 的二进制（storage_test）会真的生效。
inline bool raft_partitioned(const ReplicaID& from, const ReplicaID& to) {
#ifdef ADVISKV_ENABLE_CRASH_TEST
    static const std::unordered_set<std::string> blocked = [] {
        std::unordered_set<std::string> pairs;
        const char* spec = std::getenv("ADVISKV_RAFT_PARTITION");
        if (spec == nullptr || *spec == '\0') {
            return pairs;
        }
        std::string text(spec);
        size_t begin = 0;
        while (begin < text.size()) {
            const size_t end = text.find(',', begin);
            const std::string pair = text.substr(begin, end == std::string::npos ? std::string::npos : end - begin);
            if (!pair.empty()) {
                pairs.insert(pair);
            }
            if (end == std::string::npos) {
                break;
            }
            begin = end + 1;
        }
        return pairs;
    }();
    return blocked.find(from.to_string() + ">" + to.to_string()) != blocked.end();
#else
    (void)from;
    (void)to;
    return false;
#endif
}

}  // namespace adviskv::storage::testhook
