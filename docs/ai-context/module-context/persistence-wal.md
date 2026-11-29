# 模块上下文：WAL 持久化与崩溃恢复 (WAL, WriteBuffer & Recovery)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.wal`, `com.workflow.writebuffer`, `com.workflow.recovery`  
> **适用审查**: WAL 追加写、Group Commit 组提交、WriteBuffer 批量刷库、崩溃恢复与重放  

---

## 1. 核心持久化流水线

持久化流水线负责在极端吞吐下实现零数据丢失与崩溃自愈：

```
[ChangeSet]
     │
     ▼
AsyncPipelineCommitter
     │
     ▼
WalGroupCommitDispatcher (4 通道 Group Commit)
     │ 聚合多个命令的日志追加，统一 fsync
     ▼
[WAL 刷盘成功 ──▶ 向调用方返回 ACK]
     │
     ▼
WriteBuffer (并发缓冲队列)
     │ 按分片或跨分片攒批 (默认 batch=200, linger=50ms)
     ▼
MyBatisStorageSink (真实落库)
     │ 执行批量 SQL，推进 shard_flush_offset Checkpoint
     ▼
[MySQL 业务表持久化完成]
```

---

## 2. 关键组件运作规则

### 2.1 WAL 组提交 (`WalGroupCommitDispatcher`)
- 默认维护 4 个并发提交通道（`wal-channel-count: 4`）；
- 将多个并发命令的 `ChangeSet` 序列化结果聚合在单个批次中，仅执行一次物理磁盘 `fsync`；
- 极大摊销磁盘 I/O 成本，将写入延迟稳定控制在低毫秒级。

### 2.2 异步落库缓冲 (`WriteBuffer` & `MyBatisStorageSink`)
- **跨分片批量优化**: 开启 `write-buffer-cross-shard-enabled: true` 后，系统可聚合最多 32 个 ChangeSet 或 256 个实体进行跨分片大批次写入，极大降低数据库事务开启频率；
- **二分故障隔离 (Binary Search Isolation)**: 若大批次写入遭遇不可重试的数据库异常（如 SQL 语法或数据越界），`WriteBuffer` 会自动对该批次执行二分拆解重试，精准定位坏数据行并转入 `dead_letter` 表隔离，严禁导致整批正常数据全部回退丢弃。

---

## 3. 崩溃恢复机制 (`RecoveryOrchestrator`)

### 3.1 恢复触发时机
服务进程异常退出或断电重启后，在 Spring 容器就绪后第一时间由 `RecoveryOrchestrator.recover()` 启动。

### 3.2 恢复三步法
1. **获取检查点**: 从 `shard_flush_offset` 表查询各个分片已成功落库的最大 LSN（`last_flushed_lsn`）；
2. **重放未落盘 WAL**: 读取磁盘 WAL 文件中所有 `lsn > last_flushed_lsn` 的 `ChangeSet`，逐条送入 `WriteBuffer` 重新刷库，并恢复其包含的 `ExecutionToken` 快照；
3. **重建 Join 半汇聚状态 (`rebuildJoinArrivals`)**: 从 `join_arrival` 表拉取未完成汇聚的到达记录，注入内核内存集合 (`kernel.seedJoinArrival`)。

### 3.3 恢复核心原则 (Strict Invariants)
> **原则**: **恢复过程只重建状态，绝不重新执行业务决策！**
- 恢复阶段仅仅是重放已经持久化的 `ChangeSet`；
- 绝不得在恢复过程中重新触发节点签核策略或重新调用外部通知；
- 数据库主键均为确定性 Snowflake 生成（无自增主键），所有重放操作天然幂等。
