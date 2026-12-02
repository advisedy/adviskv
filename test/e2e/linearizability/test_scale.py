from ..cluster import AdvisKVCluster
from .support import Workload, run_leader_crash_scenario

# 规模档：16 个客户端打 8 个 key，每个 key 上大约两个写者在同时写，
# 判定器要搜的合法排列才够多。key 再少，同一个 key 上的写更密但判定更慢；
# key 再多就退化成互不干扰的独立 key，判定也就没了意义。
SCALE_WORKLOAD = Workload(
    concurrency=16,
    key_space=8,
    op_interval_ms=1,
    # 4 个分片，key 会散到不同分片上，路由错了也能从读的结果里看出来。
    shard_count=4,
    # 故障窗口要落在历史中间，前面先攒一段正常并发。
    prelude_ops=8000,
    # 攒够这么多操作就收工。历史长度定死，判定器看到的数据量就跟机器快慢无关，
    # 判定耗时才可预测，CI 才不会随机红。
    total_ops=20000,
    # 客户端多，集群恢复要久一点。
    recovery_timeout_s=30,
    # 两万条操作在这台 2 核机器上要跑一分多钟，套件里几个场景挤在一起还会更慢。
    # 默认的 60 秒会在攒够之前就把 workload 掐掉，所以这里单独放宽。
    workload_timeout_ms=300000,
)


def test_linearizable_under_concurrent_scale(history_checker, cluster: AdvisKVCluster, tmp_path):
    """大规模并发下的线性一致性。

    和 test_leader_crash 用同一套流程、同一套判定，只是把 workload 放大：
    两万次混合读写，八千次之后才注入 Leader 崩溃。
    """
    run_leader_crash_scenario(history_checker, cluster, tmp_path, SCALE_WORKLOAD)
