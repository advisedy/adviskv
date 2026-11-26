#pragma once

#include "common/status.h"
#include "meta/model/model.h"

namespace adviskv::meta {

class MetaStore;
class MetaStoreTxn;
class DdlService;

// 只更新 Table phase，不负责副本放置。
class TableReconciler {
private:
    friend class DdlService;

    explicit TableReconciler(MetaStore* store);

    Status run_();
    Status reconcile_table_(Table& table);
    Status finalize_creating_table_(Table& table);
    Status finalize_resizing_table_(Table& table);
    Status finalize_table_until_ready_(Table& table, TablePhase waiting_phase);
    Status ensure_all_shards_ok_(MetaStoreTxn& txn, Table& table, bool& all_shards_ok);
    Status finalize_absent_table_(Table& table);
    Status ensure_all_shards_deleted_(MetaStoreTxn& txn, Table& table, bool& all_shards_deleted);

    MetaStore* store_{nullptr};
};

}  // namespace adviskv::meta
