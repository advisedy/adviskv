#include "storage/raft/state_machine/kv_state_machine.h"

#include <memory>
#include <utility>

#include "common/define.h"
#include "common/metrics/metrics.h"
#include "common/model/model.h"
#include "common/status.h"
#include "storage/engine/map_engine.h"
#include "storage/model/model.h"

namespace adviskv::storage {
namespace {

void record_state_machine_apply_op(WriteOpType op) {
    switch (op) {
        case WriteOpType::PUT:
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_put");
            break;
        case WriteOpType::DEL:
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_del");
            break;
        case WriteOpType::NONE:
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_none");
            break;
        default:
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_unknown");
            break;
    }
}

}  // namespace

KvStateMachine::KvStateMachine(EngineType engine_type) {
    switch (engine_type) {
        case EngineType::MAP:
            engine_ = std::make_unique<MapEngine>();
            break;
        default:
            break;
    }
}

ApplyResult KvStateMachine::apply(const LogEntry& entry) {
    ADVISKV_METRICS_TIMER("storage_state_machine_apply");
    ADVISKV_METRICS_COUNTER("storage_state_machine_apply_request");
    record_state_machine_apply_op(entry.op_type);

    if (!entry.request_id.empty()) {
        if (!is_kv_write_op(entry.op_type)) {
            return {Status::INVALID_ARGUMENT("request_id is only valid for PUT or DEL")};
        }
        if (const auto* existing = find_request(entry.request_id)) {
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_request_id_skipped");
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_success");
            return {Status::OK(), existing->retry_status(RequestRecord::request_payload_hash(entry))};
        }
    }

    Status status;
    switch (entry.op_type) {
        case WriteOpType::PUT:
            status = engine_->put(entry.key, entry.value);
            break;
        case WriteOpType::DEL:
            status = engine_->del(entry.key);
            break;
        case WriteOpType::NONE:
            break;
        default:
            status = Status::INVALID_ARGUMENT("not a KV state machine entry");
            break;
    }
    if (status.fail()) {
        ADVISKV_METRICS_COUNTER("storage_state_machine_apply_failure");
        return {status};
    }

    if (!entry.request_id.empty()) {
        request_history_.remember({entry.request_id, RequestRecord::request_payload_hash(entry)});
        ADVISKV_METRICS_COUNTER("storage_state_machine_request_record_insert");
    }
    ADVISKV_METRICS_COUNTER("storage_state_machine_apply_success");
    return {};
}

Status KvStateMachine::restore(const SnapshotData& snapshot) {
    if (!engine_) return Status::ERROR("engine is nullptr");
    for (const auto& record : snapshot.request_records) {
        if (record.request_id.empty()) return Status::INVALID_ARGUMENT("snapshot contains an empty request_id");
    }
    RETURN_IF_INVALID_STATUS(engine_->clear())
    request_history_.clear();
    for (const auto& kv : snapshot.kvs) {
        RETURN_IF_INVALID_STATUS(engine_->put(kv.first, kv.second))
    }
    for (const auto& record : snapshot.request_records)
        request_history_.remember(record);
    return Status::OK();
}

Status KvStateMachine::get(const Key& key, Value& value) const { return engine_->get(key, value); }

Status KvStateMachine::capture_snapshot(SnapshotData& snapshot) const {
    ADVISKV_METRICS_TIMER("storage_state_machine_capture_snapshot");

    if (!engine_) {
        return Status{StatusCode::ERROR, "engine is nullptr"};
    }

    SnapshotData data;
    data.kvs = engine_->dump_all();
    data.request_records = request_history_.dump_all();

    snapshot = std::move(data);
    return Status::OK();
}

const RequestRecord* KvStateMachine::find_request(const std::string& request_id) const {
    return request_history_.find(request_id);
}

}  // namespace adviskv::storage
