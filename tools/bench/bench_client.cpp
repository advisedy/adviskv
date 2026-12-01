#include <fmt/core.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <limits>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "common/arg_parser.h"
#include "bench_options.h"
#include "common/define.h"
#include "common/metrics/latency_recorder.h"
#include "common/metrics/metrics.h"
#include "common/status.h"
#include "common/model/model.h"
#include "meta/model/model.h"
#include "sdk/meta_admin_client.h"
#include "sdk/client.h"

namespace adviskv::bench {
namespace {

using Clock = std::chrono::steady_clock;
using WallClock = std::chrono::system_clock;

int64_t wall_time_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               WallClock::now().time_since_epoch())
        .count();
}

class RequestTraceWriter {
   public:
    explicit RequestTraceWriter(const std::string& path) : path_(path) {
        if (!path_.empty()) {
            output_.open(path_, std::ios::out | std::ios::trunc);
        }
    }

    bool valid() const { return path_.empty() || output_.is_open(); }

    void record(int64_t request_id, bool read_request, int64_t start_ns,
                int64_t end_ns, const Status& status) {
        if (path_.empty()) {
            return;
        }

        std::lock_guard<std::mutex> lock(mutex_);
        output_ << "{\"request_id\":" << request_id
                << ",\"read\":" << (read_request ? "true" : "false")
                << ",\"start_unix_ns\":" << start_ns
                << ",\"end_unix_ns\":" << end_ns
                << ",\"ok\":" << (status.ok() ? "true" : "false")
                << ",\"status_code\":"
                << static_cast<int32_t>(status.code()) << "}\n";
    }

   private:
    std::string path_;
    std::ofstream output_;
    std::mutex mutex_;
};

struct BenchStats {
    std::atomic<int64_t> success{0};
    std::atomic<int64_t> failure{0};
    LatencyRecorder latency;
};

struct BenchResult {
    bool ok{true};
    int64_t requests{0};
    int64_t success{0};
    int64_t failure{0};
    double elapsed_s{0.0};
    double attempted_qps{0.0};
    double success_qps{0.0};
    double failure_rate{0.0};
    int64_t sdk_unknown_final{0};
    int64_t sdk_route_refreshes{0};
    LatencyRecorder::LatencySummary latency;
};

bool parse_args(int argc, char** argv, BenchOptions* options) {
    ArgParser parser;
    parser.add_string("meta_host", options->meta_host);
    parser.add_int32("meta_port", options->meta_port);
    parser.add_string("db", options->db);
    parser.add_string("table", options->table);
    parser.add_string("zone", options->zone);
    parser.add_string("resource_pool", options->resource_pool);
    parser.add_int32("shard_count", options->shard_count);
    parser.add_int32("replica_count", options->replica_count);
    parser.add_string("workload", options->workload);
    parser.add_double("read_ratio", options->read_ratio);
    parser.add_int32("threads", options->threads);
    parser.add_int64("requests", options->requests);
    parser.add_int64("key_count", options->key_count);
    parser.add_int32("value_size", options->value_size);
    parser.add_int64("warmup_requests", options->warmup_requests);
    parser.add_int32("timeout_ms", options->timeout_ms);
    parser.add_int32("sdk_rpc_timeout_ms", options->sdk_rpc_timeout_ms);
    parser.add_int32("sdk_write_timeout_ms", options->sdk_write_timeout_ms);
    parser.add_int32("sdk_read_timeout_ms", options->sdk_read_timeout_ms);
    parser.add_int32("sdk_max_retries", options->sdk_max_retries);
    parser.add_int32("sdk_route_max_retries", options->sdk_route_max_retries);
    parser.add_int32("sdk_retry_delay_ms", options->sdk_retry_delay_ms);
    parser.add_int32("sdk_route_shard_refresh_interval_ms",
                     options->sdk_route_shard_refresh_interval_ms);
    parser.add_string("output_json", options->output_json);
    parser.add_string("workload_ready_file", options->workload_ready_file);
    parser.add_string("request_trace_jsonl", options->request_trace_jsonl);
    parser.add_string("metrics_http_host", options->metrics_http_host);
    parser.add_int32("metrics_http_port", options->metrics_http_port);
    parser.add_string("metrics_http_path", options->metrics_http_path);
    parser.add_int32("metrics_hold_seconds", options->metrics_hold_seconds);
    return parser.parse(argc, argv);
}

bool validate_options(const BenchOptions& options) {
    if (options.workload != "put" && options.workload != "get" &&
        options.workload != "mixed") {
        fmt::print(stderr, "--workload must be put, get, or mixed\n");
        return false;
    }
    if (options.threads <= 0 || options.requests < 0 ||
        options.key_count <= 0 || options.value_size < 0 ||
        options.warmup_requests < 0) {
        fmt::print(
            stderr,
            "--threads and --key_count must be positive; --requests, "
            "--value_size, and --warmup_requests must be non-negative\n");
        return false;
    }
    if (options.read_ratio < 0.0 || options.read_ratio > 1.0) {
        fmt::print(stderr, "--read_ratio must be in [0.0, 1.0]\n");
        return false;
    }
    if (options.meta_port <= 0 ||
        options.timeout_ms <= 0 || options.shard_count <= 0 ||
        options.replica_count < 0 || options.sdk_rpc_timeout_ms <= 0 ||
        options.sdk_write_timeout_ms <= 0 || options.sdk_read_timeout_ms <= 0 ||
        options.sdk_max_retries < 0 ||
        options.sdk_route_max_retries < 0 ||
        options.sdk_retry_delay_ms < 0 ||
        options.sdk_route_shard_refresh_interval_ms < 0 ||
        options.metrics_http_port < 0 || options.metrics_hold_seconds < 0) {
        fmt::print(stderr,
                   "ports, timeout, shard/replica counts, and metrics config "
                   "invalid\n");
        return false;
    }
    if (options.db.empty() || options.table.empty() || options.zone.empty() ||
        options.resource_pool.empty()) {
        fmt::print(stderr,
                   "--db, --table, --zone, and --resource_pool must not be "
                   "empty\n");
        return false;
    }
    if (options.key_count > std::numeric_limits<int32_t>::max()) {
        fmt::print(stderr, "--key_count is too large\n");
        return false;
    }
    return true;
}

bool init_metrics(const BenchOptions& options) {
    if (options.metrics_http_port == 0) {
        return true;
    }

    MetricsOptions metrics_options;
    metrics_options.http_enable = true;
    metrics_options.http_host = options.metrics_http_host;
    metrics_options.http_port = options.metrics_http_port;
    metrics_options.http_path = options.metrics_http_path;

    Status status = AdvisMetrics::get_instance().init(metrics_options);
    if (status.fail()) {
        fmt::print(stderr, "metrics init failed: {}\n", status.to_string());
        return false;
    }
    fmt::print("[bench] metrics listening on {}:{}{}\n",
               metrics_options.http_host, metrics_options.http_port,
               metrics_options.http_path);
    return true;
}

void record_stage_result(const std::string& stage, bool success) {
    ADVISKV_METRICS_COUNTER("bench_stage_" + stage + "_done");
    if (success) {
        ADVISKV_METRICS_COUNTER("bench_stage_" + stage + "_success");
    } else {
        ADVISKV_METRICS_COUNTER("bench_stage_" + stage + "_failure");
    }
}

std::string make_key(int64_t index) {
    return fmt::format("bench-key-{:012d}", index);
}

std::string make_value(const BenchOptions& options, int64_t index) {
    std::string value = fmt::format("bench-value-{:012d}", index);
    if (static_cast<int32_t>(value.size()) < options.value_size) {
        value.resize(static_cast<size_t>(options.value_size), 'x');
    } else if (static_cast<int32_t>(value.size()) > options.value_size) {
        value.resize(static_cast<size_t>(options.value_size));
    }
    return value;
}

sdk::KVClient make_client(const BenchOptions& options) {
    sdk::KVClientConf conf;
    conf.db_name = options.db;
    conf.table_name = options.table;
    conf.meta_host = options.meta_host;
    conf.meta_port = options.meta_port;
    conf.rpc_timeout_ms = options.sdk_rpc_timeout_ms;
    conf.write_timeout_ms = options.sdk_write_timeout_ms;
    conf.read_timeout_ms = options.sdk_read_timeout_ms;
    conf.max_retries = options.sdk_max_retries;
    conf.route_max_retries = options.sdk_route_max_retries;
    conf.retry_delay_ms = options.sdk_retry_delay_ms;
    conf.route_shard_refresh_interval_ms =
        options.sdk_route_shard_refresh_interval_ms;
    conf.log.level = sdk::LogLevel::WARN;
    return sdk::KVClient(conf);
}

bool wait_bench_table_ready(const BenchOptions& options, const sdk::MetaAdminClient& admin) {
    const auto deadline = Clock::now() + std::chrono::milliseconds(options.timeout_ms);
    while (Clock::now() < deadline) {
        sdk::TableInfo info;
        const Status status = admin.get_table(options.db, options.table, &info);
        if (status.ok() && info.phase == meta::TablePhase::READY) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return false;
}

bool prepare_bench_table(const BenchOptions& options) {
    ADVISKV_METRICS_TIMER("bench_stage_prepare_table");
    ADVISKV_METRICS_COUNTER("bench_stage_prepare_table_start");

    const sdk::MetaAdminClient admin(
            sdk::MetaTarget{Endpoint{options.meta_host, options.meta_port}, options.timeout_ms});
    DatabaseID db_id = -1;
    Status status = admin.create_db(options.db, options.zone, &db_id);
    if (status.fail() && status.code() != StatusCode::ALREADY_EXIST) {
        fmt::print(stderr, "prepare db failed: {}\n", status.to_string());
        record_stage_result("prepare_table", false);
        return false;
    }
    TableID table_id = -1;
    status = admin.create_table(options.db, options.table, options.shard_count, options.replica_count, &table_id,
                                options.resource_pool);
    if (status.fail() && status.code() != StatusCode::ALREADY_EXIST) {
        fmt::print(stderr, "prepare table failed: {}\n", status.to_string());
        record_stage_result("prepare_table", false);
        return false;
    }
    const bool ok = wait_bench_table_ready(options, admin);
    if (!ok) {
        fmt::print(stderr, "table did not become READY within {} ms\n", options.timeout_ms);
    }
    record_stage_result("prepare_table", ok);
    return ok;
}

bool prepare_read_dataset(const BenchOptions& options) {
    ADVISKV_METRICS_TIMER("bench_stage_prepare_read_dataset");
    ADVISKV_METRICS_COUNTER("bench_stage_prepare_read_dataset_start");

    sdk::KVClient client = make_client(options);
    for (int64_t i = 0; i < options.key_count; ++i) {
        Status status = client.put(make_key(i), make_value(options, i));
        if (status.fail()) {
            record_stage_result("prepare_read_dataset", false);
            fmt::print(stderr, "prepare put failed, key={}, status={}\n",
                       make_key(i), status.to_string());
            return false;
        }
    }
    fmt::print("prepared readable dataset: keys={}\n", options.key_count);
    record_stage_result("prepare_read_dataset", true);
    return true;
}

bool should_read(const BenchOptions& options, std::mt19937_64& rng) {
    if (options.workload == "get") {
        return true;
    }
    if (options.workload == "put") {
        return false;
    }
    std::uniform_real_distribution<double> dist(0.0, 1.0);
    return dist(rng) < options.read_ratio;
}

Status execute_one(sdk::KVClient* client, const BenchOptions& options,
                   int64_t request_id, bool read_request, const char* phase) {
    int64_t key_index = request_id % options.key_count;
    Key key = make_key(key_index);
    if (read_request) {
        Value value;
        return client->get(key, &value);
    }
    return client->put(key, make_value(options, request_id), fmt::format("bench-{}-{}", phase, request_id));
}

void run_worker(const BenchOptions& options, std::atomic<int64_t>* next_request,
                int64_t request_count, BenchStats* stats, bool record_stats,
                int32_t worker_id, const char* phase,
                RequestTraceWriter* trace_writer) {
    sdk::KVClient client = make_client(options);
    std::mt19937_64 rng(static_cast<uint64_t>(
        Clock::now().time_since_epoch().count() + worker_id));

    while (true) {
        int64_t request_id = next_request->fetch_add(1);
        if (request_id >= request_count) {
            break;
        }

        bool read_request = should_read(options, rng);

        auto start = Clock::now();
        const int64_t start_ns = wall_time_ns();
        Status status = execute_one(&client, options, request_id, read_request, phase);
        const int64_t end_ns = wall_time_ns();
        if (!record_stats) {
            continue;
        }
        auto end = Clock::now();
        int64_t latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(end - start)
                .count();
        stats->latency.record(latency_us);
        if (status.ok()) {
            stats->success.fetch_add(1);
        } else {
            stats->failure.fetch_add(1);
        }
        if (trace_writer != nullptr) {
            trace_writer->record(request_id, read_request, start_ns, end_ns,
                                 status);
        }
    }
}

BenchResult run_phase(const BenchOptions& options, int64_t request_count,
                      bool record_stats) {
    if (request_count <= 0) {
        return BenchResult{};
    }
    ADVISKV_METRICS_TIMER(record_stats ? "bench_stage_workload"
                                       : "bench_stage_warmup");
    ADVISKV_METRICS_COUNTER(record_stats ? "bench_stage_workload_start"
                                         : "bench_stage_warmup_start");

    BenchStats stats;
    RequestTraceWriter trace_writer(record_stats ? options.request_trace_jsonl
                                                 : "");
    if (!trace_writer.valid()) {
        fmt::print(stderr, "failed to open request_trace_jsonl '{}'\n",
                   options.request_trace_jsonl);
        record_stage_result(record_stats ? "workload" : "warmup", false);
        BenchResult result;
        result.ok = false;
        return result;
    }
    const char* phase = record_stats ? "workload" : "warmup";
    std::atomic<int64_t> next_request{0};
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(options.threads));

    auto start = Clock::now();
    for (int32 i = 0; i < options.threads; ++i) {
        int32 worker_id = i;
        workers.emplace_back([&, worker_id]() -> void {
            run_worker(options, &next_request, request_count, &stats,
                       record_stats, worker_id, phase,
                       record_stats ? &trace_writer : nullptr);
        });
    }
    for (std::thread& worker : workers) {
        worker.join();
    }
    auto end = Clock::now();

    BenchResult result;
    result.requests = request_count;
    result.success = stats.success.load();
    result.failure = stats.failure.load();
    result.elapsed_s = std::chrono::duration<double>(end - start).count();
    if (result.elapsed_s > 0.0) {
        result.attempted_qps = to<double>(request_count) / result.elapsed_s;
        result.success_qps = to<double>(result.success) / result.elapsed_s;
    }
    result.failure_rate =
        to<double>(result.failure) / to<double>(request_count);
    result.latency = stats.latency.summary();
    record_stage_result(record_stats ? "workload" : "warmup", true);
    return result;
}

bool write_json(const BenchOptions& options, const BenchResult& result) {
    if (options.output_json.empty()) {
        return true;
    }
    std::ofstream out(options.output_json);
    if (!out) {
        fmt::print(stderr, "failed to open output_json '{}'\n",
                   options.output_json);
        return false;
    }
    out << "{\n"
        << fmt::format("  \"workload\": \"{}\",\n", options.workload)
        << fmt::format("  \"threads\": {},\n", options.threads)
        << fmt::format("  \"key_count\": {},\n", options.key_count)
        << fmt::format("  \"value_size\": {},\n", options.value_size)
        << fmt::format("  \"read_ratio\": {:.6f},\n", options.read_ratio)
        << fmt::format("  \"warmup_requests\": {},\n", options.warmup_requests)
        << fmt::format("  \"requests\": {},\n", result.requests)
        << fmt::format("  \"success\": {},\n", result.success)
        << fmt::format("  \"failure\": {},\n", result.failure)
        << fmt::format("  \"elapsed_s\": {:.6f},\n", result.elapsed_s)
        << fmt::format("  \"attempted_qps\": {:.6f},\n", result.attempted_qps)
        << fmt::format("  \"success_qps\": {:.6f},\n", result.success_qps)
        << fmt::format("  \"failure_rate\": {:.6f},\n", result.failure_rate)
        << fmt::format("  \"sdk_unknown_final\": {},\n", result.sdk_unknown_final)
        << fmt::format("  \"sdk_route_refreshes\": {},\n",
                       result.sdk_route_refreshes)
        << "  \"latency_us\": {\n"
        << fmt::format("    \"count\": {},\n", result.latency.count)
        << fmt::format("    \"min\": {},\n", result.latency.min_us)
        << fmt::format("    \"avg\": {:.3f},\n", result.latency.avg_us)
        << fmt::format("    \"p50\": {},\n", result.latency.p50_us)
        << fmt::format("    \"p95\": {},\n", result.latency.p95_us)
        << fmt::format("    \"p99\": {},\n", result.latency.p99_us)
        << fmt::format("    \"max\": {}\n", result.latency.max_us) << "  }\n"
        << "}\n";
    return true;
}

void print_result(const BenchOptions& options, const BenchResult& result) {
    fmt::print(
        "benchmark result\n"
        "  workload: {}\n"
        "  threads: {}\n"
        "  requests: {}\n"
        "  success: {}\n"
        "  failure: {}\n"
        "  failure_rate: {:.4f}\n"
        "  sdk_unknown_final: {}\n"
        "  sdk_route_refreshes: {}\n"
        "  elapsed_s: {:.6f}\n"
        "  attempted_qps: {:.2f}\n"
        "  success_qps: {:.2f}\n"
        "  min_us: {}\n"
        "  avg_us: {:.2f}\n"
        "  p50_us: {}\n"
        "  p95_us: {}\n"
        "  p99_us: {}\n"
        "  max_us: {}\n",
        options.workload, options.threads, result.requests, result.success,
        result.failure, result.failure_rate, result.sdk_unknown_final,
        result.sdk_route_refreshes, result.elapsed_s,
        result.attempted_qps, result.success_qps, result.latency.min_us,
        result.latency.avg_us, result.latency.p50_us, result.latency.p95_us,
        result.latency.p99_us, result.latency.max_us);
}

}  // namespace
}  // namespace adviskv::bench

int main(int argc, char** argv) {
    adviskv::bench::BenchOptions options;

    if (!adviskv::bench::parse_args(argc, argv, &options)) return 1;

    if (!adviskv::bench::validate_options(options)) {
        return 1;
    }

    if (!adviskv::bench::init_metrics(options)) {
        return 1;
    }

    if (!adviskv::bench::prepare_bench_table(options)) {
        return 1;
    }

    if ((options.workload == "get" || options.workload == "mixed")) {
        if (!adviskv::bench::prepare_read_dataset(options)) {
            return 1;
        }
    }

    if (options.warmup_requests > 0) {
        fmt::print("warmup start: requests={}\n", options.warmup_requests);
        IGNORE_RESULT(
            adviskv::bench::run_phase(options, options.warmup_requests, false));
        fmt::print("warmup done\n");
    }

    const int64_t route_refresh_baseline =
        adviskv::AdvisMetrics::get_instance().counter_value(
            "sdk_route_cache_refresh_table_routes_request");

    if (!options.workload_ready_file.empty()) {
        std::ofstream ready(options.workload_ready_file,
                            std::ios::out | std::ios::trunc);
        if (!ready) {
            fmt::print(stderr, "failed to open workload_ready_file '{}'\n",
                       options.workload_ready_file);
            return 1;
        }
        ready << adviskv::bench::wall_time_ns() << '\n';
        ready.flush();
        if (!ready.good()) {
            fmt::print(stderr, "failed to write workload_ready_file '{}'\n",
                       options.workload_ready_file);
            return 1;
        }
    }

    adviskv::bench::BenchResult result =
        adviskv::bench::run_phase(options, options.requests, true);
    if (!result.ok) {
        return 1;
    }
    auto& metrics = adviskv::AdvisMetrics::get_instance();
    result.sdk_unknown_final =
            metrics.counter_value("sdk_put_unknown_final") +
            metrics.counter_value("sdk_delete_unknown_final");
    result.sdk_route_refreshes =
        metrics.counter_value("sdk_route_cache_refresh_table_routes_request") -
        route_refresh_baseline;
    adviskv::bench::print_result(options, result);
    bool write_json_ok = false;
    {
        ADVISKV_METRICS_TIMER("bench_stage_write_json");
        ADVISKV_METRICS_COUNTER("bench_stage_write_json_start");
        write_json_ok = adviskv::bench::write_json(options, result);
    }
    if (!write_json_ok) {
        adviskv::bench::record_stage_result("write_json", false);
        return 1;
    }
    adviskv::bench::record_stage_result("write_json", true);

    if (options.metrics_hold_seconds > 0) {
        fmt::print("[bench] hold for metrics scrape: seconds={}\n",
                   options.metrics_hold_seconds);
        std::this_thread::sleep_for(
            std::chrono::seconds(options.metrics_hold_seconds));
    }
    return 0;
}
