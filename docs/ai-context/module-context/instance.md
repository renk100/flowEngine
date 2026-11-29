# 模块上下文：流程实例与启动服务 (Instance & Start Service)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.instance`  
> **适用审查**: 流程实例创建、启动优化、实例查询与生命周期变更  

---

## 1. 核心职责

`com.workflow.instance` 包负责流程实例的生命周期开端与对外查询：
- 校验发起人权限（`AUTO_ACTIVATE` 等）；
- 生成全局唯一流程实例 ID（Snowflake）；
- 驱动根 Token 创建并推动流程自 START 节点启动；
- 提供读己之写的强一致性流程状态查询。

---

## 2. 流程启动机制与绕过优化 (Start Direct Bypass)

### 2.1 为什么新建实例允许绕过 Worker 排队
- 针对**已有实例**的审批命令，必须经过 `SerialShardExecutor` 排队，是为了消除同实例并发修改竞争；
- 但对**全新发起的实例**而言，其 `instanceId` 刚刚生成，此时**绝对不可能存在同实例的前序命令竞争**；
- 因此，当配置 `workflow.async-start-bypass-worker=true` 时，服务层在完成定义解析和权限校验后，允许在当前 HTTP 请求线程中直接调用 `startDirect` 驱动内核，免去一次分片入队与 Worker 线程上下文切换，使启动 P99 延迟降低 50% 以上。

### 2.2 绕过优化的严格边界 (Invariants)
> **重要保证**: `startDirect` 仅仅绕过了分片 Worker 的排队步骤，**绝对没有跳过 WAL 持久化、ChangeSet 组装、WriteBuffer 批量落库或恢复机制中的任何一环**！
- 客户端仍然必须等待启动 `ChangeSet` 在 WAL 中 `fsync` 确认后，才能收到成功响应；
- 随后若继续发起审批等后续命令，依然严格回归分片单写者队列中执行。

---

## 3. `startDirect` 六阶段处理流

1. **解析定义快照**: 从 `ProcessDefinitionRegistry` 按 Key 和版本获取只读 `CompiledDefinition`，定位 `startNodeKey`；
2. **初始化根 Token**: 创建 `ExecutionToken.root(tokenId, startNodeKey, processDefId, version)`，绑定定义版本；
3. **内核初始调度**: 调用 `kernel.schedule`，内核驱动 Token 自 START 节点自动流转至首个人工审批节点；
4. **组装启动原子信封**: 合并实例元数据、初始节点激活、流转轨迹、变量快照与 `PROCESS_STARTED` 领域事件；
5. **WAL 确认**: 调用 `durableCommitter.submit(changeSet).join()` 保证日志落盘（唯一 ACK 点）；
6. **更新本地缓存与 WriteBuffer**: 同步更新 L1 Token 缓存、注册节点状态 Holder，并将变更推入 `WriteBuffer` 异步落库。

---

## 4. 读已之写查询实现 (Read-After-Write Consistency)

由于在 `ASYNC` 提交模式下，MySQL 落库存在异步缓冲窗口，直接通过原生 SQL 查表可能读不到刚刚启动或流转的最新状态。

`InstanceQueryService` 实现了多级合并查询策略：
1. **L1 缓存优先**: 查询 `L1ExecutionTokenCache` 与 `InstanceStateHolder`，若命中直接返回最新运行态；
2. **待落库索引叠加**: 查询 `PendingChangeSetIndex`，将尚未刷入 MySQL 的在途变更与数据库已有行做内存合并；
3. **数据库回源**: 缓存未命中时回退查询 `process_instance` 与 `current_nodes` 表。
确保用户在发起或审批后立刻发起的详情查询始终具备强一致性。
