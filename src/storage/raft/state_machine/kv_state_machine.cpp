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
        case WriteOpType::CAS:
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_cas");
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

    if (!entry.request_id.empty() && !is_kv_write_op(entry.op_type)) {
        Status err = Status::INVALID_ARGUMENT("request_id is only valid for PUT, DEL or CAS");
        return ApplyResult{err, err};
    }

    if (!entry.request_id.empty() && is_kv_write_op(entry.op_type)) {
        RequestRecord existing;
        if (request_history_.find(entry.request_id, existing).ok()) {
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_request_id_skipped");
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_success");
            Status op_status = existing.matches(entry)
                                       ? existing.apply_status
                                       : Status::INVALID_ARGUMENT("request_id was reused with a different write");
            return ApplyResult{Status::OK(), std::move(op_status)};
        }
    }

    Status op_status = Status::OK();
    switch (entry.op_type) {
        case WriteOpType::PUT: {
            Status status = engine_->put(entry.key, entry.value);
            if (status.fail()) {
                ADVISKV_METRICS_COUNTER("storage_state_machine_apply_failure");
                return ApplyResult{status, status};
            }
            break;
        }
        case WriteOpType::DEL: {
            Status status = engine_->del(entry.key);
            if (status.fail()) {
                ADVISKV_METRICS_COUNTER("storage_state_machine_apply_failure");
                return ApplyResult{status, status};
            }
            break;
        }
        case WriteOpType::CAS: {
            Value current;
            Status get_status = engine_->get(entry.key, current);
            if (get_status.code() == StatusCode::KEY_NOT_FOUND) {
                op_status = Status::KEY_NOT_FOUND();
                ADVISKV_METRICS_COUNTER("storage_state_machine_apply_cas_key_not_found");
                break;
            }
            if (get_status.fail()) {
                ADVISKV_METRICS_COUNTER("storage_state_machine_apply_failure");
                return ApplyResult{get_status, get_status};
            }
            if (current != entry.expected) {
                op_status = Status::CONDITION_NOT_MET();
                ADVISKV_METRICS_COUNTER("storage_state_machine_apply_cas_precondition_failed");
                break;
            }
            Status status = engine_->put(entry.key, entry.value);
            if (status.fail()) {
                ADVISKV_METRICS_COUNTER("storage_state_machine_apply_failure");
                return ApplyResult{status, status};
            }
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_cas_success");
            break;
        }
        case WriteOpType::NONE:
            break;
        default: {
            ADVISKV_METRICS_COUNTER("storage_state_machine_apply_failure");
            Status err{StatusCode::ERROR};
            return ApplyResult{err, err};
        }
    }

    if (!entry.request_id.empty() && is_kv_write_op(entry.op_type)) {
        if (request_history_.insert(RequestRecord{
                    entry.request_id, entry.op_type,
                    RequestRecord::request_payload_hash(entry.op_type, entry.key, entry.value, entry.expected),
                    op_status})) {
            ADVISKV_METRICS_COUNTER("storage_state_machine_request_record_insert");
        }
    }
    ADVISKV_METRICS_COUNTER("storage_state_machine_apply_success");
    return ApplyResult{Status::OK(), std::move(op_status)};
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
        request_history_.upsert(record);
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

Status KvStateMachine::find_request(const std::string& request_id, RequestRecord& record) const {
    return request_history_.find(request_id, record);
}

}  // namespace adviskv::storage
