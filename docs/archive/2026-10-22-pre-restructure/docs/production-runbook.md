# 生产运行手册

本项目只使用 Java、Spring Boot、MySQL 和 Redis，不依赖 etcd、ZooKeeper 或其他协调组件。

## 节点归属

每个实例的分片和节点归属固定计算：

```text
shard = floorMod(hash(instanceId), WORKFLOW_SHARD_COUNT)
owner = shard % WORKFLOW_NODE_COUNT
```

节点配置：

```text
WORKFLOW_SHARD_COUNT=4096
WORKFLOW_NODE_ID=0
WORKFLOW_NODE_COUNT=1
WORKFLOW_WORKER_COUNT=CPU 核数或经过压测的固定值
WORKFLOW_COMMAND_QUEUE_CAPACITY=1000
```

同一实例的所有命令必须进入同一分片，分片内串行执行，分片之间并行执行。节点不负责的实例命令会被拒绝，调用方应按路由重新发送到正确节点。

## 扩缩容

静态取模不支持无感热扩容。扩缩容步骤：

1. 停止接收新命令或将网关切换到维护状态。
2. 等待所有节点 Worker 队列排空，检查 WAL 和 WriteBuffer 积压。
3. 使用新的 `WORKFLOW_NODE_COUNT` 重新计算节点集合。
4. 逐节点启动新配置。
5. 通过业务查询和 WAL 检查点确认实例状态没有重复推进。
6. 恢复网关流量。

节点异常退出后，先停止旧节点流量，再用新的节点集合重新部署。本地文件 WAL 重放保证已确认变更可恢复，MySQL pending_change 仅作为异步镜像，Execution Runtime 的 LSN CAS 防止旧节点恢复后覆盖新状态。

## 背压处理

WriteBuffer 和分片命令队列都是有界的。队列满不是正常成功状态：

- 未进入 WAL 的命令应返回系统繁忙并由调用方退避重试。
- 已经写入本地 WAL 但未进入本地 WriteBuffer 的变更保留在 WAL 文件，由启动恢复继续重放；进入 MySQL 后再写入 `pending_change` 镜像。
- 不允许通过调大无界队列掩盖数据库或网络故障。

## 故障检查

重点检查以下数据：

- `pending_change` 中 `status=0` 的积压数量。
- `shard_flush_offset.last_flushed_lsn` 是否持续推进。
- `dead_letter` 中的待处理数量。
- `instance_flag.has_pending_error` 是否出现增长。
- 应用日志中的 `shardKey`、`nodeId`、`instanceId`、`commandId`、`traceId` 和 `lsn`。

## 数据库恢复

启动时 `RecoveryOrchestrator` 按分片检查点读取未落库 WAL，并按 LSN 顺序重新投入 WriteBuffer。恢复完成前不应将节点标记为完全接流量状态。
WAL 同时携带 Execution Tree 快照；恢复会先按 LSN 重建主/父/子 Execution，再补刷任务、变量、审计和 Join 变更。

## 性能验收

必须在固定节点数、固定流程定义、固定任务数量和固定数据库规模下记录 P50/P95/P99、CPU、GC、MySQL TPS、WAL 批量大小、队列积压和恢复耗时。README 中的性能目标不是实测承诺。
