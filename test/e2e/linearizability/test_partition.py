import re
import time

import pytest

from ..cluster import AdvisKVCluster
from .support import (
    HISTORY_KEY,
    TABLE_ARGS,
    history_put,
    prepare_table,
    route_leader_port,
    route_replicas,
    run_history_checker,
    start_history_workload,
    stop_history_workload,
    storage_services,
    strip_ansi,
    successful_clients_since,
    wait_for_workload,
)

PROBE_RE = re.compile(r"\[ REPLICA_PROBE \].*")


def wait_for_new_leader(cluster: AdvisKVCluster, old_leader_port: int, timeout_s: float = 30) -> int:
    deadline = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < deadline:
        output = cluster.run_client("--case=route_dump", f"--key={HISTORY_KEY}", *TABLE_ARGS)
        if output.returncode == 0:
            leader = route_leader_port(output.stdout)
            if leader is not None and leader != old_leader_port:
                return leader
            last = leader
        time.sleep(0.5)
    pytest.fail(f"majority did not elect a new Leader; last={last}")


def test_majority_keeps_linearizable_while_old_leader_is_partitioned(
        history_checker, cluster: AdvisKVCluster, tmp_path):
    prepare_table(cluster)
    warm = cluster.run_client("--case=basic_kv", *TABLE_ARGS, "--key_count=4")
    assert warm.returncode == 0, warm.stdout

    replicas = route_replicas(cluster)
    leaders = [replica for replica in replicas if replica["role"] == "LEADER"]
    assert len(leaders) == 1, replicas
    old_leader = leaders[0]
    others = [replica for replica in replicas if replica["role"] != "LEADER"]
    assert len(others) == 2, replicas
    # 双向切断旧 Leader 与另外两个副本之间的 Raft 流量。
    pairs = []
    for follower in others:
        pairs.append(f"{old_leader['replica_id']}>{follower['replica_id']}")
        pairs.append(f"{follower['replica_id']}>{old_leader['replica_id']}")
    env = {"ADVISKV_RAFT_PARTITION": ",".join(pairs)}
    for service in storage_services():
        cluster.set_service_env(service, env)
    cluster.restart()
    prepare_table(cluster)
    new_leader_port = wait_for_new_leader(cluster, old_leader["port"])

    history = tmp_path / "history.jsonl"
    log = tmp_path / "e2e_client.log"
    stop = tmp_path / "stop-workload"
    process = start_history_workload(cluster, history, log, stop)
    try:
        wait_for_workload(process, log, "all SDK clients reading and writing", 60,
                          lambda: successful_clients_since(history, 0))
        partition_ns = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        wait_for_workload(
            process, log, "reads and writes on the majority side", 30,
            lambda: successful_clients_since(history, partition_ns),
        )
    finally:
        # 停掉后台负载后再单独写 probe 值：history.jsonl 同一时刻只能有一个写进程，
        # 不然 O_APPEND 的多次 write 会把两行 JSON 交织在一起。
        stop_history_workload(process, stop, log)

    try:
        # 少数派 Leader 仍然活着，但不能把写报成功。
        put_probe = cluster.run_client(
            "--case=replica_probe", f"--replica_port={old_leader['port']}", f"--key={HISTORY_KEY}",
            "--replica_op=put", "--value=minority-write", *TABLE_ARGS, timeout_ms=2000)
        assert put_probe.returncode == 0, put_probe.stdout
        line = " ".join(PROBE_RE.findall(strip_ansi(put_probe.stdout)))
        assert line, put_probe.stdout
        # 先确认这个副本还活着：连不上说明进程/网络不通，那是"没测到"，
        # 不是"少数派正确地拒绝了写"，两者不能混为一谈。
        assert "unreachable=true" not in line, line
        assert "ok=true" not in line, line

        majority_value = "majority-written-value"
        assert history_put(cluster, history, "partition-write-key", majority_value,
                           "--sdk_max_retries=5", "--sdk_write_timeout_ms=15000")[0] == "ok"

        # 旧 Leader 也不该把多数派已经确认的新值读出来。
        get_probe = cluster.run_client(
            "--case=replica_probe", f"--replica_port={old_leader['port']}", "--key=partition-write-key",
            "--replica_op=get", *TABLE_ARGS, timeout_ms=2000)
        assert get_probe.returncode == 0, get_probe.stdout
        get_line = " ".join(PROBE_RE.findall(strip_ansi(get_probe.stdout)))
        assert get_line, get_probe.stdout
        # 同上：副本得还在，否则这次读根本没读到东西。
        assert "unreachable=true" not in get_line, get_line
        assert f"value={majority_value}" not in get_line, get_line
    finally:
        for service in storage_services():
            cluster.clear_service_env(service)
        cluster.restart()
        prepare_table(cluster)

    run_history_checker(history_checker, history)
