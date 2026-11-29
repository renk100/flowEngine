# 事务边界与持久化约束 (Transaction Constraints & Data Consistency)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 事务边界与一致性模型

`flowEngine` 采用 **WAL 先行持久化 + 异步批量落库 (Write-Ahead Logging with Async WriteBuffer)** 的最终一致性高吞吐架构。

```
[HTTP 请求]
     │
     ▼
[内存计算] ──────▶ 产出不可变 ChangeSet
     │
     ▼
[WAL 追加] ──────▶ fsync 刷盘 (Durable ACK 唯一边界)
     │
     ├───────────▶ 向客户端返回 HTTP 200 (数据已永久持久化，绝不丢失)
     ▼
[WriteBuffer] ───▶ 异步攒批队列
     │
     ▼
[MySQL 事务] ────▶ MyBatisStorageSink.flushBatch() 执行批量写与 Checkpoint 推进
```

### 1.1 客户端 ACK 的持久化承诺
- **唯一等待点**: 客户端调用返回 HTTP 200 的先决条件是 WAL 日志成功追加并执行 `fsync`（或者在强一致 `MYSQL` 提交模式下事务提交成功）；
- **落库与 ACK 解耦**: 在默认 `ASYNC` 模式下，向客户端返回 200 时，数据可能尚未写入 MySQL 业务表。但这并不意味着数据有丢失风险，因为 WAL 文件已持久化，进程即使在此刻宕机，也可通过重放完全恢复；
- **读己之写保证**: 刚刚提交的写操作在数据库可能短暂未可见，但系统通过内存 `InstanceStateHolder`、L1 `ExecutionTokenCache` 与强一致查询视图提供实时的读己之写支持。

---

## 2. 严格的事务分层约束 (Transaction Layering Rules)

在代码审查中，若发现以下事务反模式，必须判定为违规：

### 2.1 严禁在业务执行层开启数据库事务
- **禁止在 Controller / Service / Kernel / NodeExecutor 上标注 `@Transactional`**:
  - 核心执行链（`ApprovalController` -> `SerialShardExecutor` -> `DefaultWorkflowKernel` -> `NodeExecutor`）**绝对严禁**开启 Spring 数据库声明式事务；
  - 避免将数据库连接持有时间拉长至整个调度流程，杜绝事务未提交期间持有连接导致的连接池耗尽。

### 2.2 数据库物理事务仅允许存在于底层持久化 Sink 中
- 数据库物理事务被严格限制在 `MyBatisStorageSink.flushBatch()` 及其关联的恢复重放逻辑内；
- 每次落库将同一分片或跨分片聚合的多个 `ChangeSet` 在一个统一的数据库事务中批量执行，并在事务内更新 `shard_flush_offset` 检查点。

---

## 3. 数据库表设计与批量写约束

### 3.1 严格禁止物理外键约束 (No Foreign Key Constraints)
- **基线约束**: 所有业务表（`process_instance`, `node_aggregate`, `task_instance`, `execution_runtime`, `form_variable`, `task_relation` 等）**严禁定义数据库外键 (FOREIGN KEY)**；
- **原因**: 异步批量落库时，多个实体的 Insert / Update 并发执行。物理外键会在 MySQL 内部引发跨表的行锁或间隙锁竞争，极易导致高并发下的数据库死锁（Deadlock）；
- **完整性保障**: 数据的关联完整性由分片串行执行顺序、`ChangeSet` 原子信封和应用层版本 CAS 自行闭环保障。

### 3.2 批量落库的确定性排序 (Deterministic Table Write Ordering)
为避免多通道或跨分片写入时不同事务以不同顺序锁定多张表而产生数据库死锁，`MyBatisStorageSink` 必须严格遵循固定的表写入次序：

$$\text{process\_instance} \longrightarrow \text{node\_aggregate} \longrightarrow \text{task\_instance} \longrightarrow \text{execution\_runtime} \longrightarrow \text{form\_variable} \longrightarrow \text{task\_relation} \longrightarrow \text{audit\_log} \longrightarrow \text{event\_outbox}$$

---

## 4. 事务性发件箱 (Event Outbox Pattern)

1. **同批生成与原子落地**:
   - 流程流转产生的外部领域事件（如 `PROCESS_STARTED`, `NODE_STARTED`, `TASKS_CREATED`, `SUB_PROCESS_COMPLETED`）必须作为 `ChangeSet` 的一部分生成并存入 `event_outbox` 表；
   - 严禁在 Kernel 或 NodeExecutor 中通过 HTTP / MQ 客户端直接同步向外部发送通知。

2. **异步安全派发**:
   - 后台 `EventDispatcher` 使用 `SELECT ... FOR UPDATE SKIP LOCKED` 批量获取已落地事件，并异步投递给外部监听器；
   - 即使派发失败，依靠租约过期机制自动重试，确保“至少投递一次 (At-least-once)”；
   - 外部监听器（如 `SubProcessCompletionListener`）必须基于事件 ID 实现**消费幂等**。

---

## 5. 乐观锁冲突处理策略 (Optimistic Locking Convergence)

- 核心表具备乐观锁版本控制（如 `node_aggregate.version`, `task_instance.version`, `form_variable.version`）；
- `WriteBuffer` 在批量落库遭遇 `OptimisticConflictException` 时，视为**正常的业务并发收敛**；
- 系统应做适当收敛与日志记录，**不得盲目将其作为未捕获异常抛出至顶层报警系统**，也不得将整批任务直接转入死信表。
