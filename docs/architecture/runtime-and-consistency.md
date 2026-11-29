# 运行时、持久化与一致性

`ChangeSet` 是一次节点推进的统一状态变更单元，包含实例、任务、变量和事件等变更。它让 WAL、批量写入、指标、重试和恢复拥有共同边界。

![持久化与恢复数据流](diagrams/03-persistence-dataflow.svg)

## 提交链路

1. 内核在实例顺序边界内生成 ChangeSet，并更新必要本地运行态。
2. `AsyncPipelineCommitter` 追加 WAL；`WalGroupCommitDispatcher` 在 flush durable 后返回确认。
3. 只有已 durable 的 ChangeSet 才能进入 `WriteBuffer`。
4. `MyBatisStorageSink` 批量写 MySQL 并推进 checkpoint。
5. 缓存刷新/失效和 Outbox/事件投递以持久化状态为前提，消费必须幂等。

## 恢复窗口

![崩溃恢复](diagrams/06-crash-recovery.svg)

`RecoveryOrchestrator` 读取每个 shard 的数据库 checkpoint，选择其后的 WAL，幂等补写并重建 join arrivals 等运行态。

- WAL 已写、DB 未提交：重放补写。
- DB 已提交、完成标记未写：以唯一键/LSN 去重。
- WAL 截断、校验失败、磁盘满：不确认成功，隔离并告警。
- 外部事件已调用：消费者按事件 ID 幂等。

## 性能验证

![并发与顺序边界](diagrams/05-concurrency-ordering.svg)

批量必须验证数据库实际 SQL 次数、事务数、锁等待、WAL/Redo、IOPS 和 P95/P99。HTTP 请求合并但数据库仍逐条执行，只是伪批量。缓存同时记录命中率、容量、热点与失效；线程池、队列、连接池必须在实际压测中协同调整。
