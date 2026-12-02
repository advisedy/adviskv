# 真实集群测试

真实集群测试统一放在这里，需要 Go 1.22+ 构建 Porcupine 检查器。

## 目录分工

- `driver/`：C++ driver，用真实 SDK 发请求，并把操作历史记到 `history.jsonl`；
- `linearizability/`：pytest，负责拉起集群、注入故障、收历史、调用检查器；
- `history_check/`：Go 程序，离线读 `history.jsonl`，用 Porcupine 判断这段历史是否满足线性一致性。

## 覆盖的场景

- Leader 崩溃、切主和原节点重启；
- 写已提交、但进程在回包前退出（客户端看到 `UNKNOWN`，恢复后值必须还在）；
- 少数派旧 Leader 与多数派之间的 Raft 网络分区；
- 大规模并发：16 个客户端混合读写 8 个 key / 4 个分片，先攒八千次正常读写，再注入 Leader 崩溃，最后跑满两万次操作。

规模场景和故障场景共用同一套 driver 和判定流程，只是 `Workload` 档位不同：

| 档位 | 客户端 | key 空间 | 间隔 | 分片 | 操作数 |
|---|---|---|---|---|---|
| 故障场景（默认） | 4 | 2 | 50ms | 1 | 不固定，流程走完就停 |
| 规模场景 | 16 | 8 | 1ms | 4 | 两万条左右 |

key 空间小了，同一个 key 上的并发写才多，判定器要搜的合法排列才多；key 空间大了就退化成
互不干扰的独立 key，判定也就没了意义。规模场景按操作数收工，是为了让判定器看到的数据量
跟机器快慢无关，判定耗时可预测，CI 才不会随机红。

## 运行

```bash
./scripts/e2e_pytest.sh                                        # 全部
./scripts/e2e_pytest.sh -q -k test_linearizable_during_leader_crash   # 单个场景
./scripts/e2e_pytest.sh -q -k test_linearizable_under_concurrent_scale # 规模场景
```

## 失败诊断

每个场景的产物都写在 pytest 的临时目录里：`history.jsonl`（操作历史）、`e2e_client.log`（driver 日志），
`fault.json`（故障时间线）。CI 固定用 `--basetemp=build/pytest`，所以失败时可以直接从构建产物里捞。

检查器的判定规则见 [history_check/README.md](history_check/README.md)。
