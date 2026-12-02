from ..cluster import AdvisKVCluster
from .support import run_leader_crash_scenario


def test_linearizable_during_leader_crash(history_checker, cluster: AdvisKVCluster, tmp_path):
    run_leader_crash_scenario(history_checker, cluster, tmp_path)
