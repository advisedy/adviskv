#pragma once

#include <cstdint>
#include <string>

#include "sdk/config.h"

namespace adviskv::e2e {

struct Options {
    std::string case_name{"basic_kv"};
    std::string meta_host{"127.0.0.1"};
    int32_t meta_port{50048};
    std::string db{"e2e_db"};
    std::string table{"e2e_table"};
    std::string zone{"dc1"};
    std::string resource_pool{"default"};
    int32_t shard_count{1};
    int32_t replica_count{3};
    int32_t key_count{8};
    int32_t table_count{100};       // Meta 并发测试创建多少张表
    int32_t concurrency{4};        // Meta 并发测试的 worker 数量
    // 并发 workload 在几个 key 之间轮转。key 越少，同一个 key 上的并发写越多，
    // 线性一致性判定器要搜的排列才越多；key 太多就退化成互不干扰的独立 key，判定失去意义。
    int32_t key_space{2};
    // 并发 workload 每次操作之间的间隔。调小可以显著拉高操作数，放大判定器的搜索空间。
    int32_t op_interval_ms{50};
    // 等待类操作的总超时时间。linearizability case 还拿它当整个 workload 的运行上限，
    // 所以规模档要单独传一个更大的值，否则攒够操作数之前就被掐掉。
    int32_t timeout_ms{60000};
    int32_t poll_interval_ms{500};  // 两次重试之间sleep多久。
    int32_t sdk_rpc_timeout_ms{3000};   // SDK 的单次 RPC 超时
    std::string history_path;
    std::string stop_file;
    int32_t replica_port{0};
    std::string key{"probe-key"};
    std::string value{"probe-value"};
    std::string replica_op{"get"};
    // -1 表示沿用 SDK 默认值。
    int32_t sdk_max_retries{-1};
    int32_t sdk_write_timeout_ms{-1};
    int32_t sdk_read_timeout_ms{-1};
    sdk::LogLevel sdk_log_level{sdk::LogLevel::INFO};
    bool enable_sdk_log_callback{true};  // 是否允许sdk内部的日志输出
};

}  // namespace adviskv::e2e
