#pragma once

#include <memory>

#include "common/define.h"
#include "common/published_view.h"
#include "common/status.h"
#include "sdk/config.h"
#include "sdk/model.h"

namespace adviskv::sdk {

class MetaRouteClient;

class RouteCache {
public:
    RouteCache(const KVClientConf& conf, const MetaRouteClient* route_client);
    ~RouteCache();

    DISALLOW_COPY_AND_ASSIGN(RouteCache)

    Status init();
    void stop();

    Status resolve_route(const Key& key, ShardRoute* route);
    Status refresh(Milliseconds timeout = Milliseconds::zero());

private:
    struct TableRouteSnapshot;
    class RefreshTask;

    Status lookup_cached_route_(const Key& key, ShardRoute* route) const;
    Status publish_table_routes_(TableRouteInfo table_routes);

    KVClientConf conf_;
    const MetaRouteClient* route_client_{nullptr};
    PublishedView<TableRouteSnapshot> snapshot_;
    std::unique_ptr<RefreshTask> refresh_task_;
};

}  // namespace adviskv::sdk
