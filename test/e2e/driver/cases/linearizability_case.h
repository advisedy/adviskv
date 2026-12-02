#pragma once

#include "e2e_options.h"

namespace adviskv::e2e {

bool run_linearizability_case(const Options& options);
bool run_linearizability_probe(const Options& options);
bool run_prepare_table_case(const Options& options);
bool run_route_dump_case(const Options& options);
bool run_history_put_case(const Options& options);
bool run_history_get_case(const Options& options);
bool run_replica_probe_case(const Options& options);

}  // namespace adviskv::e2e
