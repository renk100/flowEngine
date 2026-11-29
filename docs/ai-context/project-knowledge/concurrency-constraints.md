# 并发控制与竞态约束 (Concurrency Constraints & Shard Model)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 三层并发控制体系

`flowEngine` 通过三层递进的并发控制机制，彻底消除了传统流程引擎中普遍存在的数据库行锁争用与并发状态覆盖问题：

```
第一层：命令级 ──▶ 幂等守卫 (IdempotencyGuard)
                    拦截重复提交与网络重试，相同 commandId + payloadHash 直接复用结果
第二层：实例级 ──▶ 分片单写者 (SerialShardExecutor)
                    4096 虚拟分片，同实例命令严格排队 FIFO 串行执行，跨实例高度并行
第三层：数据级 ──▶ 实体乐观锁 (Optimistic Locking Version)
                    底层落库与恢复重放时的最终 CAS 防护
```

---

## 2. 深入理解“分片单写者串行”机制

### 2.1 核心定义与澄清
- **不是全局串行**: 整个系统并非只有一个线程在处理任务；系统内置 32 个（可配）并发 Worker 线程，服务 4096 个虚拟分片。
- **不是每实例一个线程**: 4096 个分片队列共享 Worker 线程池，空闲分片不占用任何线程资源。
- **准确语义**:
  > **对任意特定的一个流程实例而言，在任何时刻都至多只有一个 Worker 线程在执行属于该实例的命令，且同一实例的多条命令严格按照到达时间 FIFO 顺序排队执行。**

### 2.2 工作原理 (`SerialShardExecutor`)
1. **分片定位**:
   $$\text{shardKey} = \text{hash}(\text{instanceId}) \pmod{4096}$$
2. **入队与单写者抢占**:
   - 命令被放入对应 `SerialShard` 的并发 FIFO 队列；
   - 线程通过 `scheduled.compareAndSet(false, true)` 原子争夺该分片的调度权；
   - 只有 CAS 成功的线程才能启动 `drainOne` 循环消费该分片中的命令；
   - 当前批次执行完毕且队列为空时，释放 `scheduled` 标志位；若队列中已有新命令堆积，立即自动触发下一轮调度。
3. **消除乐观锁重试**:
   - 传统设计中，两人同时审批同一个会签节点的两个任务，会并发读取并修改同一个 `NodeState`，必然导致一方 CAS 失败并昂贵重试；
   - 在分片单写者模型下，两条命令进入同一分片排队，第一条执行完并生成新 `NodeState` 后，第二条命令才在最新的状态快照上执行，**在架构结构上使并发覆盖变为不可能**。

---

## 3. 并发不变量与代码审查红线

### 3.1 严格保护同实例单写者边界
- **禁止在 Kernel / NodeExecutor 内部启动未受管异步线程修改实例**:
  - 调度内核在执行某一实例的命令期间，**严禁**使用 `CompletableFuture.runAsync` 等异步构件并行修改属于该实例的 `ExecutionToken` 或 `NodeState`。
  - 所有实例状态流转必须由当前的单写者 Worker 线程同步计算完成。

### 3.2 共享组件的绝对线程安全性
- **编译制品必须绝对只读**:
  - `CompiledDefinition` 注册在 `ProcessDefinitionRegistry` 中，被所有实例跨线程、跨分片高频并发读取；
  - 严禁在 `CompiledDefinition` 及其子对象中保留任何非 `final` 字段或可变集合。
- **路由策略无状态约束 (Stateless RouteStrategy)**:
  - 所有的 `RouteStrategy`（如 `ParallelRouteStrategy`, `ExclusiveRouteStrategy`）在 Spring 容器中均为**单例**；
  - 策略类内部**严禁包含任何成员变量状态**，必须是完全基于入参 `RouteContext` 进行计算的纯函数。

### 3.3 死锁预防准则 (Deadlock Prevention)
- **单分片锁定原则**:
  - 一条命令在执行过程中只与当前实例所在的分片队列交互，严禁在持有分片处理权的同时去同步等待或请求另一个分片的处理权；
  - 子流程与父流程跨实例流转通过事件 Outbox 异步投递解耦，绝不进行两实例间的双向同步分片锁定，彻底杜绝分布式死锁。

---

## 4. 集群分片归属与故障转移 (Cluster Ownership)

在多节点集群部署环境下（`node-count > 1`）：

1. **分片归属计算**:
   - `ModuloShardOwnership` 按照 `instanceId % nodeCount == nodeId` 确定实例归属；
   - 若命令被错误路由至非本地节点，抛出 `InstanceNotLocalException` (`WF-3102`)，调用端或网关层应根据实例 ID 正确转发到目标节点，严禁盲目原地重试。

2. **节点心跳与租约**:
   - 每个工作节点通过 `NodeHeartbeatService` 每 10 秒在 `node_heartbeat` 表刷新租约；
   - 租约超过 30 秒未更新被判定为节点宕机，允许存活节点安全接管其分片，并由 `RecoveryOrchestrator` 执行 WAL 恢复重放。
