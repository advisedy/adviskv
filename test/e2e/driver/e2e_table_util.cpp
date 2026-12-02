#include "e2e_table_util.h"

#include <fmt/core.h>

#include "e2e_assert.h"
#include "meta/model/model.h"
#include "sdk/meta_admin_client.h"

namespace adviskv::e2e {
namespace {

sdk::MetaAdminClient make_admin(const Options& options) {
    return sdk::MetaAdminClient(
            sdk::MetaTarget{Endpoint{options.meta_host, options.meta_port}, options.timeout_ms});
}

// create_db/create_table 在测试里会被重复执行，ALREADY_EXIST 视为成功。
bool ok_or_exist(const Status& status, std::string* error) {
    if (status.ok() || status.code() == StatusCode::ALREADY_EXIST) {
        return true;
    }
    if (error != nullptr) {
        *error = status.msg();
    }
    return false;
}

}  // namespace

bool create_db(E2EContext* context, std::string* error) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    DatabaseID db_id = -1;
    return ok_or_exist(admin.create_db(options.db, options.zone, &db_id), error);
}

bool create_table(E2EContext* context, std::string* error) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    TableID table_id = -1;
    return ok_or_exist(admin.create_table(options.db, options.table, options.shard_count, options.replica_count,
                                          &table_id, options.resource_pool),
                       error);
}

bool drop_table(E2EContext* context, std::string* error) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    const Status status = admin.drop_table(options.db, options.table);
    if (status.ok()) {
        return true;
    }
    if (error != nullptr) {
        *error = status.msg();
    }
    return false;
}

bool alter_table_replica_count(E2EContext* context, int32_t replica_count, std::string* error) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    TableID table_id = -1;
    const Status status =
            admin.alter_table_replica_count(options.db, options.table, replica_count, &table_id);
    if (status.ok()) {
        return true;
    }
    if (error != nullptr) {
        *error = status.msg();
    }
    return false;
}

bool wait_table_normal(E2EContext* context) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    std::string last_error;
    return eventually(
            "table normal", options,
            [&]() {
                sdk::TableInfo info;
                const Status status = admin.get_table(options.db, options.table, &info);
                if (status.fail()) {
                    return CheckResult::fail(status.msg());
                }
                if (info.phase != meta::TablePhase::READY) {
                    return CheckResult::fail(fmt::format("phase={}, last_error={}", static_cast<int32_t>(info.phase),
                                                         info.last_error_msg));
                }
                // 表已存在但规格不同的时候，create_table 返回 ALREADY_EXIST，调用方会当成功放过去。
                // 这里对一下真实分片数，免得用例以为自己跑在 4 个分片上，其实只有 1 个。
                if (info.shard_count != options.shard_count) {
                    return CheckResult::fail(
                            fmt::format("shard_count={}, expected={}", info.shard_count, options.shard_count));
                }
                return CheckResult::pass(fmt::format("db_id={}, table_id={}, shards={}, replicas={}", info.db_id,
                                                     info.table_id, info.shard_count, info.replica_count));
            },
            &last_error);
}

bool wait_table_replica_count(E2EContext* context, int32_t replica_count) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    std::string last_error;
    return eventually(
            fmt::format("table replica_count {}", replica_count), options,
            [&]() {
                sdk::TableInfo info;
                const Status status = admin.get_table(options.db, options.table, &info);
                if (status.fail()) {
                    return CheckResult::fail(status.msg());
                }
                if (info.phase != meta::TablePhase::READY) {
                    return CheckResult::fail(fmt::format("phase={}, replica_count={}, last_error={}",
                                                         static_cast<int32_t>(info.phase), info.replica_count,
                                                         info.last_error_msg));
                }
                if (info.replica_count != replica_count) {
                    return CheckResult::fail(
                            fmt::format("replica_count={}, expected={}", info.replica_count, replica_count));
                }
                return CheckResult::pass(fmt::format("table_id={}, replica_count={}", info.table_id,
                                                     info.replica_count));
            },
            &last_error);
}

bool wait_table_deleted(E2EContext* context) {
    const Options& options = context->options();
    sdk::MetaAdminClient admin = make_admin(options);
    std::string last_error;
    return eventually(
            "table deleted", options,
            [&]() {
                sdk::TableInfo info;
                const Status status = admin.get_table(options.db, options.table, &info);
                if (status.code() == StatusCode::TABLE_NOT_FOUND) {
                    return CheckResult::pass(status.msg());
                }
                if (status.fail()) {
                    return CheckResult::fail(status.msg());
                }
                if (info.phase == meta::TablePhase::DELETED) {
                    return CheckResult::pass("table phase is DELETED");
                }
                return CheckResult::fail(fmt::format("phase={}, last_error={}", static_cast<int32_t>(info.phase),
                                                     info.last_error_msg));
            },
            &last_error);
}

bool prepare_table(E2EContext* context) {
    std::string error;
    if (!create_db(context, &error)) {
        print_fail("create database", error);
        return false;
    }
    print_pass("create database", context->options().db);

    if (!create_table(context, &error)) {
        print_fail("create table", error);
        return false;
    }
    print_pass("create table", fmt::format("{}.{}", context->options().db, context->options().table));

    return wait_table_normal(context);
}

bool remove_table(E2EContext* context) {
    std::string error;
    if (!drop_table(context, &error)) {
        print_fail("drop table", error);
        return false;
    }
    return wait_table_deleted(context);
}

}  // namespace adviskv::e2e
