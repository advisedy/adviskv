import time

import pytest

from ..cluster import AdvisKVCluster
from .support import (
    TABLE_ARGS,
    history_get,
    history_put,
    prepare_table,
    replica_probe,
    run_history_checker,
    storage_services,
)

CRASH_KEY = "crash-after-commit-key"
CRASH_VALUE = "crash-after-commit-value"


def test_committed_write_survives_process_death_before_reply(
        history_checker, cluster: AdvisKVCluster, tmp_path):
    prepare_table(cluster)
    warm = cluster.run_client("--case=basic_kv", *TABLE_ARGS, "--key_count=4")
    assert warm.returncode == 0, warm.stdout

    marker = tmp_path / "crash.marker"
    env = {
        "ADVISKV_ENABLE_CRASH_POINT": "storage.put.after_commit",
        "ADVISKV_CRASH_KEY": CRASH_KEY,
        "ADVISKV_CRASH_MARKER": str(marker),
    }
    for service in storage_services():
        cluster.set_service_env(service, env)
    cluster.restart()
    prepare_table(cluster)
    # 重启后先等出一个真正 ready 的 Leader，避免把「还没选主」误判成故障注入。
    assert replica_probe(cluster) is not None

    history = tmp_path / "history.jsonl"
    result, _ = history_put(cluster, history, CRASH_KEY, CRASH_VALUE,
                            "--sdk_max_retries=10", "--sdk_write_timeout_ms=30000")
    # 客户端可能拿到 UNKNOWN，也可能用同一个 request_id 重试到新 Leader 后拿到 OK。
    assert result in {"ok", "unknown"}, result
    assert marker.exists(), "crash point did not fire; the write was not committed before the reply"

    crashed = [service for service in storage_services() if not cluster.is_service_running(service)]
    assert len(crashed) == 1, crashed
    cluster.start_service(crashed[0])
    prepare_table(cluster)

    deadline = time.monotonic() + 30
    last = ""
    while time.monotonic() < deadline:
        result, value = history_get(cluster, history, CRASH_KEY)
        if result == "ok":
            assert value == CRASH_VALUE, value
            break
        if result == "not_found":
            pytest.fail("a committed write disappeared after the Leader was replaced")
        last = result
        time.sleep(0.5)
    else:
        pytest.fail(f"committed value was not readable after failover; last={last}")

    run_history_checker(history_checker, history)
