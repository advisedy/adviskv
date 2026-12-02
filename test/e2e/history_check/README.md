# 离线检查 SDK 读写历史

这个测试工具只读 `e2e_client --case=linearizability` 产生的 `history.jsonl`，不连接集群。可以用失败产物复查：

```bash
cd test/e2e/history_check
go test -mod=readonly ./...
go build -mod=readonly -o /tmp/kv-history-check .
/tmp/kv-history-check /path/to/history.jsonl            # 默认 120 秒判定超时
/tmp/kv-history-check /path/to/history.jsonl 300        # 自定义超时秒数
```

- 每行是一条 SDK `PUT` 或 `GET`，含客户端 ID、key、调用和返回的单调时钟纳秒数、值以及结果。行按写入文件的时间排列，检查器用调用区间判断先后。
- 模型从空表开始，按 key 独立检查：成功的 `PUT` 更新值，成功的 `GET` 必须读到当前值；`KEY_NOT_FOUND` 是可检查的读结果，不是临时错误。
- 临时失败的 `GET` 没有读结果；结果未确认的 `PUT` 则保留在历史里，允许它不生效，或者在调用开始后到观测结束前生效一次。SDK 已经返回不代表服务端停止处理。历史仍保留 SDK 原始状态码。
- 如果没有成功的 `GET` 读到某次未确认写入的 key/value，检查器可以直接选「未生效」：在只有 `PUT/GET` 的模型里，这不会改变任何读结果，能避免为停机时的每个未确认请求搜索两种可能。
- 退出码：`0` 表示本次历史通过，`1` 表示不满足线性一致性，`2` 表示输入错误或检查超时。超时不算通过。
- 判定为 `1` 时会额外打印「没能排进线性化顺序」的操作，以及搜索停住时那条线性化前缀的尾部。
  几万条操作的历史光看一个 `Illegal` 是查不出问题的，这段输出能直接指出该盯哪几个 key、哪几条读写。
