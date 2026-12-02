#include "cases/linearizability_case.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <system_error>
#include <thread>
#include <time.h>
#include <vector>

#include <fmt/core.h>
#include <nlohmann/json.hpp>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>

#include "common/proto/codec.h"
#include "storage.grpc.pb.h"

#include "e2e_assert.h"
#include "e2e_kv_util.h"
#include "e2e_route_util.h"
#include "e2e_storage_test_util.h"
#include "e2e_table_util.h"

namespace adviskv::e2e {
namespace {

constexpr char kProbeKey[] = "history-key-0";

// 探针等目标节点把副本建起来的时间上限。节点重启后要重新创建副本，
// 探针跑得早的话得等一会儿，不然会误判成"这个节点上没有副本"。
constexpr int32_t kProbeReplicaReadyTimeoutMs = 15000;

int64_t monotonic_ns() {
    // 和 pytest 的故障时间戳用同一个时钟，才能区分请求在哪个阶段发起。
    timespec now{};
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        throw std::system_error(errno, std::generic_category(), "clock_gettime");
    }
    return static_cast<int64_t>(now.tv_sec) * 1'000'000'000 + now.tv_nsec;
}

enum class HistoryOp { PUT, GET };

const char* history_result(HistoryOp op, StatusCode code) {
    switch (code) {
        case StatusCode::OK:
            return "ok";
        case StatusCode::KEY_NOT_FOUND:
            return op == HistoryOp::GET ? "not_found" : "error";
        case StatusCode::UNKNOWN:
            return op == HistoryOp::PUT ? "unknown" : "error";
        case StatusCode::RPC_ERROR:
        case StatusCode::NOT_YET_COMMIT:
        case StatusCode::NOT_LEADER:
        case StatusCode::REPLICA_NOT_FOUND:
        case StatusCode::ROUTE_NOT_FOUND:
        case StatusCode::IS_RECOVERING:
        case StatusCode::IS_FAULTED:
        case StatusCode::NOT_INIT:
        case StatusCode::RESOURCE_EXHAUSTED:
            // NOT_LEADER 也可能来自已经提议的写；最终状态又看不到 SDK 内部的重试过程。
            // 对这些临时错误不能断言写一定没有生效。
            return op == HistoryOp::PUT ? "unknown" : "unavailable";
        case StatusCode::READ_INDEX_NOT_READY:
        case StatusCode::SDK_TRY_AGAIN:
            return op == HistoryOp::GET ? "unavailable" : "error";
        default:
            return "error";
    }
}

void append_history_row(std::ofstream& history, std::mutex& mutex, const nlohmann::json& row) {
    const std::lock_guard lock(mutex);
    history << row.dump() << '\n' << std::flush;
}

nlohmann::json make_history_row(int32_t client_id, HistoryOp op, const Key& key, const Value& value,
                                const Status& status, const Value& output, int64_t call_ns, int64_t return_ns) {
    nlohmann::json row{
        {"client", client_id}, {"op", op == HistoryOp::PUT ? "put" : "get"}, {"key", key}, {"call_ns", call_ns},
        {"return_ns", return_ns}, {"result", history_result(op, status.code())},
        {"status_code", to_rpc_code(status.code())},
    };
    if (op == HistoryOp::PUT) {
        row["input"] = value;
    } else if (status.ok()) {
        row["output"] = output;
    }
    return row;
}

}  // namespace

bool run_linearizability_case(const Options& options) {
    if (options.history_path.empty() || options.stop_file.empty() || options.concurrency < 2 || options.timeout_ms <= 0) {
        print_fail("linearizability", "requires --history_path, --stop_file, >=2 clients and a positive timeout");
        return false;
    }
    if (options.key_space <= 0) {
        print_fail("linearizability", "--key_space must be positive");
        return false;
    }
    if (options.op_interval_ms < 0) {
        print_fail("linearizability", "--op_interval_ms must not be negative");
        return false;
    }
    const std::filesystem::path stop_file{options.stop_file};
    if (std::filesystem::exists(stop_file)) {
        print_fail("linearizability", "stop file already exists");
        return false;
    }

    E2EContext context(options);
    if (!prepare_table(&context)) {
        return false;
    }

    std::ofstream history;
    history.exceptions(std::ios::failbit | std::ios::badbit);
    history.open(options.history_path);
    std::mutex history_mutex;
    const auto deadline = std::chrono::steady_clock::now() + Milliseconds(options.timeout_ms);
    std::vector<std::future<void>> workers;
    print_step(fmt::format("linearizability workload: clients={}, key_space={}, op_interval_ms={}",
                             options.concurrency, options.key_space, options.op_interval_ms));
    for (int32_t id = 0; id < options.concurrency; ++id) {
        workers.emplace_back(std::async(std::launch::async, [&, id] {
            auto client = make_kv_client(options);
            for (int64_t seq = 0; std::chrono::steady_clock::now() < deadline &&
                                  !std::filesystem::exists(stop_file);
                 ++seq) {
                const bool write = (seq + id) % 2 == 0;
                const auto op = write ? HistoryOp::PUT : HistoryOp::GET;
                // key 在 key_space 个之间轮转。key 少一点，同一个 key 上的并发写就多，
                // 判定器要搜的合法顺序才多；key 太多每个 key 上的写就互不重叠，判定会退化成
                // "逐个 key 直接比对"，那样就没必要上 Porcupine 了。
                const auto key = fmt::format("history-key-{}", (seq / 2) % options.key_space);
                const Value value = fmt::format("value-{}-{}", id, seq);
                if (write) {
                    fmt::print("[ PUT_START ] {}\n", monotonic_ns());
                    std::fflush(stdout);
                }
                const auto call_ns = monotonic_ns();
                Value output;
                const Status status = write ? client.put(key, value) : client.get(key, &output);
                const auto return_ns = monotonic_ns();
                append_history_row(history, history_mutex,
                                   make_history_row(id, op, key, value, status, output, call_ns, return_ns));
                // 有意限速，保留并发，也不让离线检查被无关的吞吐量拖垮。
                // 把间隔调小就能把操作数拉起来，放大判定器的搜索空间。
                if (options.op_interval_ms > 0) {
                    std::this_thread::sleep_for(Milliseconds(options.op_interval_ms));
                }
            }
        }));
    }
    for (auto& worker : workers) {
        worker.get();
    }
    history.close();
    if (!std::filesystem::exists(stop_file)) {
        print_fail("linearizability", "workload timed out before pytest stopped it");
        return false;
    }
    return true;
}

bool run_linearizability_probe(const Options& options) {
    E2EContext context(options);
    auto rpc_options = options;
    rpc_options.timeout_ms = 1000;
    std::string last_error;
    return eventually("probe live replica", options, [&]() {
        ShardRoute route;
        std::string error;
        if (!get_route(&context, kProbeKey, &route, &error)) {
            return CheckResult::fail(error);
        }

        const bool finding_leader = options.replica_port == 0;
        Endpoint endpoint{"127.0.0.1", options.replica_port};
        if (finding_leader) {
            for (const auto& replica : route.replicas) {
                if (replica.role == ReplicaRole::LEADER) {
                    endpoint = replica.endpoint;
                    break;
                }
            }
            if (endpoint.port == 0) {
                return CheckResult::fail("Meta has not reported a Leader");
            }
        }
        ReplicaState state;
        if (!get_replica_state_for_test(endpoint, route.shard_id.table_id, route.shard_id.shard_index,
                                        rpc_options, &state, &error)) {
            return CheckResult::fail(error);
        }
        const auto expected_role = finding_leader ? ReplicaRole::LEADER : ReplicaRole::FOLLOWER;
        if (!state.exists || state.status != StorageReplicaStatus::READY || state.role != expected_role ||
            state.last_applied == 0) {
            return CheckResult::fail(fmt::format("{} not ready: role={}, status={}, last_applied={}",
                                                endpoint.to_string(), static_cast<int>(state.role),
                                                static_cast<int>(state.status), state.last_applied));
        }
        if (finding_leader) {
            fmt::print("[ LIVE_LEADER ] {}\n", endpoint.port);
        }
        return CheckResult::pass(endpoint.to_string());
    }, &last_error);
}


bool run_prepare_table_case(const Options& options) {
    E2EContext context(options);
    return prepare_table(&context);
}

bool run_route_dump_case(const Options& options) {
    E2EContext context(options);
    ShardRoute route;
    std::string error;
    if (!get_route(&context, options.key, &route, &error)) {
        print_fail("route dump", error);
        return false;
    }
    for (const RouteReplica& replica : route.replicas) {
        fmt::print("[ ROUTE_REPLICA_ID ] {} {} {}\n", replica.endpoint.port, replica.replica_id.to_string(),
                   replica.role == ReplicaRole::LEADER ? "LEADER" : "FOLLOWER");
        if (replica.role == ReplicaRole::LEADER) {
            fmt::print("[ ROUTE_LEADER ] {}:{}\n", replica.endpoint.ip, replica.endpoint.port);
        }
    }
    return true;
}

bool run_history_put_case(const Options& options) {
    if (options.history_path.empty()) {
        print_fail("history put", "--history_path is required");
        return false;
    }
    sdk::KVClient client = make_kv_client(options);
    const auto call_ns = monotonic_ns();
    const Status status = client.put(options.key, options.value);
    const auto return_ns = monotonic_ns();

    std::ofstream history(options.history_path, std::ios::app);
    if (!history.is_open()) {
        print_fail("history put", fmt::format("cannot open {}", options.history_path));
        return false;
    }
    history << make_history_row(0, HistoryOp::PUT, options.key, options.value, status, {}, call_ns, return_ns).dump()
            << '\n'
            << std::flush;
    const std::string result = history_result(HistoryOp::PUT, status.code());
    fmt::print("[ HISTORY_RESULT ] op=put result={} status={}\n", result, to_rpc_code(status.code()));
    // 用例只负责把可检查的结果写进历史；ok / unknown 都由 pytest 和 checker 判断。
    return result == "ok" || result == "unknown";
}

bool run_history_get_case(const Options& options) {
    if (options.history_path.empty()) {
        print_fail("history get", "--history_path is required");
        return false;
    }
    sdk::KVClient client = make_kv_client(options);
    Value output;
    const auto call_ns = monotonic_ns();
    const Status status = client.get(options.key, &output);
    const auto return_ns = monotonic_ns();

    std::ofstream history(options.history_path, std::ios::app);
    if (!history.is_open()) {
        print_fail("history get", fmt::format("cannot open {}", options.history_path));
        return false;
    }
    history << make_history_row(0, HistoryOp::GET, options.key, {}, status, output, call_ns, return_ns).dump()
            << '\n'
            << std::flush;
    const std::string result = history_result(HistoryOp::GET, status.code());
    fmt::print("[ HISTORY_RESULT ] op=get result={} status={}\n", result, to_rpc_code(status.code()));
    fmt::print("[ HISTORY_VALUE ] {}\n", status.ok() ? output : std::string{});
    return result == "ok" || result == "not_found" || result == "unavailable";
}

bool run_replica_probe_case(const Options& options) {
    if (options.replica_port <= 0) {
        print_fail("replica probe", "--replica_port is required");
        return false;
    }
    E2EContext context(options);
    const Endpoint target{"127.0.0.1", options.replica_port};
    ShardRoute route;
    ReplicaState state;
    std::string last_error;
    Options ready_options = options;
    ready_options.timeout_ms = std::max<int32_t>(options.timeout_ms, kProbeReplicaReadyTimeoutMs);
    const bool ready = eventually(
        "probe replica ready", ready_options,
        [&]() {
            std::string error;
            if (!get_route(&context, options.key, &route, &error)) {
                return CheckResult::fail(error);
            }
            if (!get_replica_state_for_test(target, route.shard_id.table_id, route.shard_id.shard_index,
                                            options, &state, &error)) {
                return CheckResult::fail(error);
            }
            if (!state.exists) {
                return CheckResult::fail(
                    fmt::format("{} does not host a replica of table_id={}, shard_index={}", target.to_string(),
                                route.shard_id.table_id, route.shard_id.shard_index));
            }
            if (state.status != StorageReplicaStatus::READY) {
                return CheckResult::fail(fmt::format("{} not ready: status={}", target.to_string(),
                                                     static_cast<int32_t>(state.status)));
            }
            return CheckResult::pass(target.to_string());
        },
        &last_error);
    if (!ready) {
        print_fail("replica probe", last_error);
        return false;
    }

    auto channel = grpc::CreateChannel(target.to_string(), grpc::InsecureChannelCredentials());
    auto stub = rpc::StorageService::NewStub(channel);
    grpc::ClientContext client_context;
    client_context.set_deadline(std::chrono::system_clock::now() + Milliseconds(options.timeout_ms));

    if (options.replica_op == "put") {
        rpc::PutRequest request;
        codec::encode(state.replica_id, *request.mutable_replica_id());
        request.set_key(options.key);
        request.set_value(options.value);
        request.set_request_id(fmt::format("probe-put-{}", monotonic_ns()));
        rpc::PutResponse response;
        const grpc::Status grpc_status = stub->Put(&client_context, request, &response);
        if (!grpc_status.ok()) {
            // 连不上，说明这个副本的进程/网络不通，和"副本活着但拒绝了写"是两回事。
            // 打个标记出来，用例才能把两者分开——不然节点直接挂了也会被当成
            // "少数派正确地拒绝了写"而蒙混过关。
            fmt::print("[ REPLICA_PROBE ] op=put grpc_code={} ok=false unreachable=true\n",
                       static_cast<int32_t>(grpc_status.error_code()));
            return true;
        }
        const int32_t code = response.base_rsp().code();
        fmt::print("[ REPLICA_PROBE ] op=put code={} ok={}\n", code, code == to_rpc_code(StatusCode::OK));
        return true;
    }

    rpc::GetRequest request;
    codec::encode(state.replica_id, *request.mutable_replica_id());
    request.set_key(options.key);
    rpc::GetResponse response;
    const grpc::Status grpc_status = stub->Get(&client_context, request, &response);
    if (!grpc_status.ok()) {
        fmt::print("[ REPLICA_PROBE ] op=get grpc_code={} ok=false unreachable=true\n",
                   static_cast<int32_t>(grpc_status.error_code()));
        return true;
    }
    const int32_t code = response.base_rsp().code();
    fmt::print("[ REPLICA_PROBE ] op=get code={} ok={} value={}\n", code, code == to_rpc_code(StatusCode::OK),
               code == to_rpc_code(StatusCode::OK) ? response.value() : std::string{});
    return true;
}

}  // namespace adviskv::e2e
