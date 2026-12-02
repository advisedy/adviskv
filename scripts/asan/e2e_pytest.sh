#!/usr/bin/env bash
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)/env.sh"

cd "$ROOT_DIR"
BUILD_TARGETS="meta meta_test storage storage_test e2e_client" \
  ./scripts/build.sh -DADVISKV_SANITIZER=address

exec ./scripts/e2e_pytest.sh "$@"
