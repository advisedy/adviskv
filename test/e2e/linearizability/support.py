import json
import re
import shutil
import signal
import subprocess
import time
from dataclasses import dataclass

import pytest

from ..cluster import DEFAULT_SHARD_COUNT, DEFAULT_TIMEOUT_MS, ROOT_DIR, STORAGE_COUNT


CLIENT_COUNT = 4
KEY_SPACE = 2
OP_INTERVAL_MS = 50
STORAGE_RECOVERY_TIMEOUT_S = 15
CHECKER_TIMEOUT_S = 120
# 等历史攒够指定条数的上限。两万条操作在 2 核机器上要跑一分多钟，留足余量。
HISTORY_WAIT_TIMEOUT_S = 300
TABLE_ARGS = ("--db=pytest_history_db", "--table=pytest_history_table")
HISTORY_KEY = "history-key-0"

ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*m")
ROUTE_LEADER_RE = re.compile(r"\[ ROUTE_LEADER \] [^:\s]+:(\d+)")
ROUTE_REPLICA_RE = re.compile(r"\[ ROUTE_REPLICA_ID \] (\d+) (\S+) (LEADER|FOLLOWER)")
HISTORY_RESULT_RE = re.compile(r"\[ HISTORY_RESULT \] op=(\w+) result=(\w+) status=(-?\d+)")
HISTORY_VALUE_RE = re.compile(r"\[ HISTORY_VALUE \] (.*)")


@dataclass
class Workload:
    """并发 workload 的规模档位。

    driver 的 linearizability case 靠这几个参数调节规模：客户端数量、key 空间大小、
    每次操作之间的间隔。key 空间越小，同一个 key 上的并发写越多，判定器要搜的合法
    排列才越多；key 空间太大会退化成互不干扰的独立 key，判定就没什么意义了。
    """

    concurrency: int = CLIENT_COUNT
    key_space: int = KEY_SPACE
    op_interval_ms: int = OP_INTERVAL_MS
    # 建表用几个分片。分片多了，key 会散到不同分片上，路由错误也能被读出来。
    shard_count: int = DEFAULT_SHARD_COUNT
    # driver 里 workload 的运行上限（就是 driver 的 --timeout_ms）。
    # 规模场景靠"攒够 total_ops 条"收工，这个上限只是兜底，防止机器太慢时永远跑不完；
    # 给太小了会在攒够之前就被 driver 掐掉，判成"workload timed out"。
    workload_timeout_ms: int = DEFAULT_TIMEOUT_MS
    # 历史攒到多少条之后才注入故障。0 表示不等，故障流程一开始就做（老场景）。
    prelude_ops: int = 0
    # 历史攒到多少条就收工。0 表示故障流程走完就停（老场景）。
    # 定死这个数，判定器看到的历史长度就跟机器快慢无关，判定耗时才可预测。
    total_ops: int = 0
    # 故障之后等集群恢复的超时。客户端多的时候恢复会慢一些，可以调大。
    recovery_timeout_s: int = STORAGE_RECOVERY_TIMEOUT_S


def strip_ansi(text: str) -> str:
    return ANSI_ESCAPE_RE.sub("", text)


def build_history_checker(tmp_path_factory):
    go = shutil.which("go")
    if go is None:
        pytest.fail("Go 1.22+ is required for the Porcupine history checker")
    checker = tmp_path_factory.mktemp("history-check") / "kv-history-check"
    subprocess.run([go, "build", "-mod=readonly", "-o", str(checker), "."],
                   cwd=ROOT_DIR / "test/e2e/history_check", check=True, timeout=120)
    return checker


def wait_for_workload(process, log, description, timeout_s, predicate):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        assert process.poll() is None, f"SDK workload exited: {log.read_text()}"
        result = predicate()
        if result:
            return result
        # 轮询一次要把整个历史文件读进来逐行解析，规模场景下能到几十上百毫秒。
        # 睡太短等于没歇，循环会一直占着一个核，跟正在恢复的集群抢 CPU。
        time.sleep(0.2)
    pytest.fail(f"timed out waiting for {description}; see {log}")


def successful_clients_since(history, since_ns, client_count=CLIENT_COUNT):
    successes = {"get": set(), "put": set()}
    if history.exists():
        # 忽略还在写的最后半行；检查器在进程退出后才读取完整文件。
        for line in history.read_bytes().splitlines(keepends=True):
            if line.endswith(b"\n"):
                row = json.loads(line)
                if row["op"] in successes and row["call_ns"] > since_ns and row["result"] == "ok":
                    successes[row["op"]].add(row["client"])
    return all(clients == set(range(client_count)) for clients in successes.values())


def history_op_count(history):
    """历史里已经写完多少条操作。文件末尾可能有一行没写完，要忽略。"""
    if not history.exists():
        return 0
    return sum(1 for line in history.read_bytes().splitlines(keepends=True) if line.endswith(b"\n"))


def wait_for_history_ops(process, log, history, target, timeout_s):
    """等历史攒够 target 条操作。"""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        assert process.poll() is None, f"SDK workload exited: {log.read_text()}"
        if history_op_count(history) >= target:
            return
        time.sleep(0.1)
    pytest.fail(f"timed out waiting for {target} operations in history; see {log}")


def first_announced_put_since(log, since_ns):
    for timestamp in re.findall(r"^\[ PUT_START \] (\d+)$", log.read_text(), flags=re.M):
        if int(timestamp) > since_ns:
            return int(timestamp)
    return None


def replica_probe(cluster, *args):
    result = cluster.run_client("--case=linearizability_probe", *TABLE_ARGS, *args, timeout_ms=10000)
    assert result.returncode == 0, result.stdout
    match = re.search(r"\[ LIVE_LEADER \] (\d+)", result.stdout)
    return int(match.group(1)) if match else None


def route_replicas(cluster, *args):
    result = cluster.run_client("--case=route_dump", f"--key={HISTORY_KEY}", *TABLE_ARGS, *args)
    assert result.returncode == 0, result.stdout
    return [{"port": int(port), "replica_id": replica_id, "role": role}
            for port, replica_id, role in ROUTE_REPLICA_RE.findall(strip_ansi(result.stdout))]


def route_leader_port(output: str):
    match = ROUTE_LEADER_RE.search(strip_ansi(output))
    return int(match.group(1)) if match else None


def storage_services():
    return [f"storage-{index}" for index in range(1, STORAGE_COUNT + 1)]


def read_rows(history):
    return [json.loads(line) for line in history.read_text().splitlines() if line.strip()]


def run_history_checker(checker, history, timeout_s=CHECKER_TIMEOUT_S):
    # 给 checker 的判定留够时间，外层再多给一点余量，免得进程被杀得不明不白。
    result = subprocess.run([str(checker), str(history), str(timeout_s)],
                            text=True, capture_output=True, timeout=timeout_s + 60)
    assert result.returncode == 0, f"{result.stdout}{result.stderr}\nhistory: {history}"
    return result.stdout


def start_history_workload(cluster, history, log, stop, *args, workload=None):
    workload = workload or Workload()
    return cluster.start_client(
        "--case=linearizability", *TABLE_ARGS,
        f"--concurrency={workload.concurrency}",
        f"--key_space={workload.key_space}",
        f"--op_interval_ms={workload.op_interval_ms}",
        f"--history_path={history}", f"--stop_file={stop}", *args,
        log_path=log, shard_count=workload.shard_count, timeout_ms=workload.workload_timeout_ms,
    )


def stop_history_workload(process, stop, log):
    stop.touch()
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
    assert process.returncode == 0, log.read_text()


def prepare_table(cluster, shard_count=None):
    result = cluster.run_client("--case=prepare_table_only", *TABLE_ARGS, shard_count=shard_count)
    assert result.returncode == 0, result.stdout


def history_put(cluster, history, key, value, *args):
    result = cluster.run_client("--case=history_put", f"--key={key}", f"--value={value}",
                                f"--history_path={history}", *TABLE_ARGS, *args)
    assert result.returncode == 0, result.stdout
    match = HISTORY_RESULT_RE.search(strip_ansi(result.stdout))
    assert match is not None, result.stdout
    return match.group(2), int(match.group(3))


def history_get(cluster, history, key, *args):
    result = cluster.run_client("--case=history_get", f"--key={key}", f"--history_path={history}",
                                *TABLE_ARGS, *args)
    assert result.returncode == 0, result.stdout
    match = HISTORY_RESULT_RE.search(strip_ansi(result.stdout))
    assert match is not None, result.stdout
    value_match = HISTORY_VALUE_RE.search(strip_ansi(result.stdout))
    return match.group(2), (value_match.group(1).strip() if value_match else "")


def run_leader_crash_scenario(history_checker, cluster, tmp_path, workload=None):
    """Leader 崩溃场景的完整流程，最后交给 Porcupine 判定。

    手法是：先短暂停住 Leader 进程（SIGSTOP），让它变成"接单但不处理"；等客户端
    发起一个新的 PUT 之后再杀掉它。这样那个 PUT 必然卡在飞行中，测的就是"已提交、
    但还没回包时进程死了，这个写到底活没活下来"。

    workload 决定规模。规模档会先用 prelude_ops 攒一段正常并发，再注入故障，
    这样故障窗口落在历史中间而不是开头；攒够 total_ops 就收工，历史长度固定，
    判定器看到的数据量就跟机器快慢无关了。
    """
    workload = workload or Workload()
    history = tmp_path / "history.jsonl"
    log = tmp_path / "e2e_client.log"
    stop = tmp_path / "stop-workload"
    fault_timeline = {}
    process = start_history_workload(cluster, history, log, stop, workload=workload)

    paused_service = None
    try:
        if workload.prelude_ops > 0:
            wait_for_history_ops(process, log, history, workload.prelude_ops, HISTORY_WAIT_TIMEOUT_S)
        wait_for_workload(process, log, "all SDK clients reading and writing", 120,
                          lambda: successful_clients_since(history, 0, workload.concurrency))
        leader_port = replica_probe(cluster)
        assert leader_port is not None, "live Leader probe did not report a port"
        service = cluster.service_name_for_port(leader_port)
        fault_timeline["leader"] = service
        # 先短暂停住进程，再等客户端发起 PUT，避免碰巧在两次请求中间杀掉它。
        cluster.signal_service(service, signal.SIGSTOP)
        paused_service = service
        fault_timeline["paused_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        wait_for_workload(process, log, "new SDK write after SIGSTOP", 15,
                          lambda: first_announced_put_since(log, fault_timeline["paused_ns"]))
        fault_timeline["kill_start_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        cluster.kill_service(service)
        paused_service = None
        fault_timeline["killed_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        assert not cluster.is_service_running(service), service
        wait_for_workload(
            process, log, "reads and writes while the old Leader is down", workload.recovery_timeout_s,
            lambda: successful_clients_since(history, fault_timeline["killed_ns"], workload.concurrency),
        )
        fault_timeline["restart_start_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        cluster.start_service(service)
        replica_probe(cluster, f"--replica_port={leader_port}")
        fault_timeline["restarted_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        wait_for_workload(
            process, log, "reads and writes after the old Leader restarts", workload.recovery_timeout_s,
            lambda: successful_clients_since(history, fault_timeline["restarted_ns"], workload.concurrency),
        )
        if workload.total_ops > 0:
            wait_for_history_ops(process, log, history, workload.total_ops, HISTORY_WAIT_TIMEOUT_S)
    finally:
        if paused_service is not None:
            cluster.kill_service(paused_service)
        # 故障时间线要先落盘：stop_history_workload 在 driver 退出码非 0 时会直接抛，
        # 抛了后面就执行不到，而失败的时候恰恰最需要这份时间线。
        (tmp_path / "fault.json").write_text(json.dumps(fault_timeline, indent=2) + "\n")
        stop_history_workload(process, stop, log)

    assert any(
        row["op"] == "put"
        and fault_timeline["paused_ns"] < row["call_ns"] < fault_timeline["kill_start_ns"] < row["return_ns"]
        for row in map(json.loads, history.read_text().splitlines())
    ), f"no SDK PUT overlapped the kill: {history}"

    run_history_checker(history_checker, history)
