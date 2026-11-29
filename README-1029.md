# FlowEngine：可恢复、高并发的流程运行时

FlowEngine 不是一个“收到 HTTP 请求就更新几张流程表”的 CRUD 系统。它解决的是更具体、更困难的问题：**在审批、网关、子流程、会签等流程语义不变的前提下，让大量流程实例并行推进；在任意时刻崩溃后，已确认的操作仍可恢复；同时避免每条命令都同步等待多表 MySQL 事务。**

因此，项目的核心不只是节点类型，而是四个边界：

1. **定义边界**：把 JSON/DSL 在发布时编译成不可变的 `CompiledDefinition`，请求期间不反复解析定义。
2. **实例顺序边界**：同一流程实例的命令必须 FIFO；不同实例才可以安全并行。
3. **持久化确认边界**：异步接口以 WAL durable 为可恢复确认；强一致接口以 MySQL 事务提交为确认。
4. **副作用边界**：缓存、查询视图、通知与外部回调都只能建立在可恢复持久化之后，并必须可重试、可幂等。

这份 README 按“为什么需要 → 用哪些模型 → 一次请求如何跑完 → 崩溃怎样恢复 → 如何扩展和压测”的顺序阅读。若只想快速定位源码，请跳到 [代码地图](#十一代码地图与阅读顺序)。

![运行时总体架构](docs/architecture/diagrams/01-system-architecture.svg)

## 目录

1. [先理解问题：为什么不能直接写数据库](#一先理解问题为什么不能直接写数据库)
2. [系统全景：模块如何分工](#二系统全景模块如何分工)
3. [四个核心抽象](#三四个核心抽象)
4. [定义发布：DSL 如何变成可执行图](#四定义发布dsl-如何变成可执行图)
5. [启动与审批：一条请求如何穿过系统](#五启动与审批一条请求如何穿过系统)
6. [节点执行：Kernel、Token 与 ChangeSet](#六节点执行kerneltoken-与-changeset)
7. [并发模型：为什么同实例串行、跨实例并行](#七并发模型为什么同实例串行跨实例并行)
8. [持久化、一致性与查询可见性](#八持久化一致性与查询可见性)
9. [故障恢复：WAL 与数据库出现时间差怎么办](#九故障恢复wal-与数据库出现时间差怎么办)
10. [性能设计、扩展方式与验证](#十性能设计扩展方式与验证)
11. [代码地图与阅读顺序](#十一代码地图与阅读顺序)
12. [运行、接口与文档入口](#十二运行接口与文档入口)

---

## 一、先理解问题：为什么不能直接写数据库

一个简单流程看似只需要：启动实例 → 创建待办 → 用户审批 → 改状态 → 创建下一待办。但生产环境会同时出现下列情况：

- 同一审批任务被用户重复点击，或者网络重试导致同一个命令到达两次；
- 同一实例的“审批、加签、撤回、变量更新”并发到达；
- 审批后自动穿过多个网关，产生并行 Token 或进入子流程；
- MySQL 延迟上升，若每个请求同步多表事务，HTTP 线程、连接池和锁会共同阻塞；
- 进程在“内存已更新、数据库未提交”之间崩溃；
- 数据库已经提交，但应用还没有写“完成标记”就崩溃；
- 多节点部署时，请求可能到达并不拥有该流程实例的节点。

直接在 Controller 内更新流程表会把这些问题混在一起：业务语义、并发控制、事务、重试、缓存、通知和恢复互相纠缠。FlowEngine 的做法是把它们拆开，但不拆散：

```text
HTTP 命令
  → 路由到该实例的顺序执行边界
  → Kernel 计算“本次状态变化”
  → ChangeSet 统一承载变化
  → 根据一致性模式确认 WAL 或 MySQL
  → 缓存/查询/事件在正确时机观察这些变化
```

这样做的直接收益是：节点逻辑不需要知道数据库怎样批量写；持久化层不需要理解审批策略；恢复程序只需重放 `ChangeSet`，不必重新猜测业务流程。

---

## 二、系统全景：模块如何分工

| 模块 | 主要包 | 它负责什么 | 它刻意不负责什么 |
| --- | --- | --- | --- |
| HTTP 与应用服务 | `api/controller`、`instance` | 参数校验、鉴权/幂等、接口确认语义 | 不直接推进 Token 树，不拼多表 SQL |
| 流程定义 | `definition` | DSL 解析、语义校验、图优化、版本化定义 | 不参与每次命令的数据库读取 |
| 命令路由 | `resolver` | 从任务/实例补全路由，优先索引、必要时 DB 兜底 | 不决定审批/网关业务规则 |
| 并发执行 | `runtime/worker` | 对同实例串行、跨实例并行、背压 | 不持有流程业务状态 |
| 运行时内核 | `runtime/kernel` | 选择节点运行时、解释信号、推进 Token、累计 ChangeSet | 不直接落库或发外部通知 |
| 节点语义 | `runtime/node`、`runtime/subprocess` | 审批、网关、开始/结束、子流程、会签等节点内部规则 | 不直接修改 Token 树或数据库 |
| 持久化 | `wal`、`writebuffer`、`persistence` | WAL、Group Commit、真实批量落库、checkpoint | 不重新解释流程定义 |
| 恢复与事件 | `recovery`、`event` | WAL replay、Join 状态重建、持久化后事件 | 不靠“猜测当前状态”修复数据 |
| 集群与共享状态 | `runtime/ownership`、`infra/redis`、`identity` | 实例归属、节点心跳、路由/幂等索引 | 不替代 MySQL 作为权威存储 |

### 一次业务操作的职责接力

以“审批任务”为例：

```text
ApprovalController
  └─ IdempotencyGuard：相同 commandId 与载荷只接受一次
     └─ DefaultCommandResolver：taskId → instanceId / nodeId / executionId
        └─ KernelCommandSubmitter / ShardWorkerPool：按 instanceId 进入 FIFO shard
           └─ DefaultRuntimeKernel：选择 NodeRuntime，解释节点返回的信号
              └─ ChangeSet：收集任务、变量、Token、事件、审计变化
                 └─ DurableCommitter：WAL durable 或 MySQL transaction ACK
                    └─ WriteBuffer / MyBatisStorageSink：异步真实批量写库
```

每一层只关心下一层需要的最少信息。这是性能和可靠性都可演进的前提：例如将 MySQL 写入改成真实 JDBC Batch，不应要求重写审批节点；增加新网关，不应影响 WAL 的确认协议。

---

## 三、四个核心抽象

### 1. `CompiledDefinition`：发布期的不可变执行计划

原始流程 JSON 对人友好，但对高频运行时不友好。`JsonDefinitionCompiler` 将它经过规范化、语义校验和图优化，编译成 `CompiledDefinition`。其中包含执行图、起始节点、网关跳转表、Join 依赖和节点专属配置。

它解决两个问题：

- 请求执行时不再重复解析 JSON、扫描边或临时构造网关关系；
- 一个实例绑定特定定义版本，运行时不会因为新版本发布而“串定义”。

### 2. `ExecutionRuntime`：流程 Token，而不是一行“当前节点”

流程实例可能因并行网关、子流程或会签拥有多个同时活跃的分支。`ExecutionRuntime` 是每个分支的 Token：它记录当前位置、scope、父 Token、定义版本和 Token 状态。实例不是单一光标，而是 Token 树。

这解释了为什么流程推进不能简单写成 `instance.current_node = nextNode`：并行 fork 时会生成多个子 Token；join 时则需要正确汇聚它们。

### 3. `NodeExecutionCommand`：节点执行的完整“信封”

```java
public record NodeExecutionCommand(
    ExecutionRuntime execution,
    NodeState nodeState,
    List<Command> commands,
    Map<String, Object> variables,
    CompiledDefinition compiledDefinition,
    NodeDefinitionProvider nodeDefinitionProvider) { }
```

节点运行时只读取这个信封：当前 Token、当前节点状态、命令批次、变量帧和**该实例绑定的定义版本**。它不在执行过程中再查数据库，也不从全局可变对象获取其它版本的定义数据。

### 4. `ChangeSet`：一次推进的事实单元

`ChangeSet` 将一次节点推进产生的实例状态、任务、变量、Token 快照、节点状态、流转记录和事件放入同一单元。它是 WAL 的记录内容、WriteBuffer 的队列元素和恢复的重放单位。

这意味着“审批成功”不是散乱的多条更新，而是一个可以被序列化、确认、批量写入、重试和幂等重放的状态变更集。

---

## 四、定义发布：DSL 如何变成可执行图

![定义到节点运行时](docs/architecture/diagrams/04-definition-runtime.svg)

### 编译流程

`JsonDefinitionCompiler.compileArtifacts(json)` 的高层流程是：

```text
JSON DSL
  → DefinitionDocument / AST
  → NormalizeStage：将输入规整为统一结构
  → SemanticCheckStage：检查起点、可达性、节点配置、引用关系
  → GraphOptimizeStage：构建 ExecutionGraph、jump table、join dependencies
  → CompiledDefinition：不可变、按 processDefId + version 注册
```

审批节点会解析签核策略；网关节点会编译转移边；子流程和多实例节点会编译各自配置；定义级 `transitionMode` 解析为 `SYNC` 或 `ASYNC`。错误应在发布时暴露，而不是在某条线上流程已经跑到一半时才发现。

### 为什么运行时按类型复用，而不是每份定义都组装一套 Runtime

`DefinitionScopedNodeRuntimeRouter` 建立的是固定的 `NodeType → NodeRuntime` 映射：

```text
START                  → StartNodeRuntime
END                    → EndNodeRuntime
APPROVAL               → ApprovalNodeRuntime
EXCLUSIVE/INCLUSIVE/   → 同一个 GatewayNodeRuntime
PARALLEL/JOIN_GATEWAY
SUBPROCESS             → SubProcessNodeRuntime
MULTI_INSTANCE         → MultiInstanceNodeRuntime
SERVICE_TASK/SCRIPT/   → 自动节点 Runtime；未配置时 fail-closed
TIMER
```

运行时对象共享并不表示定义数据共享。网关跳转表、子流程配置和会签 targets 仍从 `command.compiledDefinition()` 读取。因此不会出现“流程 A 的网关用了流程 B 的跳转表”的跨版本污染，同时减少每个定义重复创建路由对象的开销。

---

## 五、启动与审批：一条请求如何穿过系统

![启动与审批业务链路](docs/architecture/diagrams/02-business-flow.svg)

### 5.1 启动流程：从定义到第一待办

`POST /api/v1/instances/start` 由 `WorkflowInstanceController` 转到 `WorkflowInstanceService.start(...)`。它不是只插入一行实例数据，而是完成以下闭环：

1. 从 `ProcessDefinitionRegistry` **一次**取得对应版本的 `CompiledDefinition`；
2. 建立位于开始节点的 ROOT `ExecutionRuntime`；
3. 构造 `NodeExecutionCommand`，交给 `RuntimeKernel.schedule(...)`；
4. 自动穿过 START 和可自动执行的节点，直到首个需要等待的节点；
5. 将实例启动、当前节点、流转记录、任务、变量、事件和 Token 快照汇入同一个启动 `ChangeSet`；
6. 按所选确认语义提交；成功后更新本地运行态、路由索引和待办 feed。

伪代码如下：

```java
CompiledDefinition definition = registry.find(processDefId, version).orElseThrow();
ExecutionRuntime root = ExecutionRuntime.root(executionId, definition.startNodeKey(), processDefId, version);

NodeExecutionCommand envelope = new NodeExecutionCommand(
    root, NodeState.freshInit(instanceId, executionId, definition.startNodeKey(), 1),
    List.of(), variables, definition, nodeKey -> definition.graph().node(nodeKey).orElseThrow());

RuntimeKernelResult result = kernel.schedule(envelope, definition.transitionMode());
ChangeSet changes = result.changeSet();
changes.addExecutionSnapshot(result.execution());
durableCommitter.submit(changes).join();
```

### 启动为何可以选择绕过 Worker

新实例还未向外暴露，不存在“更早的同实例命令正在排队”的历史，因此配置 `workflow.async-start-bypass-worker=true` 时可以直入内核，删除一次队列交接和线程切换。

这不是绕过运行时或持久化：仍然经过 Kernel、ChangeSet、WAL/数据库确认、缓存发布和恢复链路。开关关闭时回退到常规 shard worker 路径。这个优化只对新实例的首次进入成立，不能类推到审批。

### 5.2 审批流程：为什么必须进入 Worker

`POST /api/v1/tasks/{taskId}/approve` 在 `ApprovalController` 中首先经 `IdempotencyGuard`，再由 `DefaultCommandResolver` 补全路由：

1. 优先在 `RouteIndex` 查询 `taskId → instanceId/nodeId/executionId`；
2. 索引未命中时从 MySQL 读取并回填；
3. 若只有实例 ID，读取活动节点；若有多个活动节点而调用方未指定节点，拒绝模糊选择；
4. 将完整 `Command` 投递到该 `instanceId` 所在 shard；
5. Worker 中执行 Kernel，返回确认结果。

审批不能绕过 Worker：同一实例可能同时收到审批、加签、撤回或变量更新。若两条命令并发修改同一 `NodeState`，会产生重复任务、错误会签计数或网关状态错乱。按实例 FIFO 是业务正确性的边界，不是可随意移除的性能负担。

---

## 六、节点执行：Kernel、Token 与 ChangeSet

### Kernel 与 NodeRuntime 的职责切分

`NodeRuntime` 只处理“当前节点内部应该产生什么结果”。例如审批节点判断会签是否达到阈值；网关节点根据变量选择分支；子流程节点创建/等待子 scope。它的最小接口是：

```java
public interface NodeRuntime {
    NodeExecutionResult execute(NodeExecutionCommand command);
}
```

`DefaultRuntimeKernel` 负责“这个结果让 Token 树怎样变化”：选择运行时、执行节点、追加通用生命周期事件、解释 `KernelSignal`、调用 `ExecutionManager` 做 `MOVE/FORK/JOIN/SPAWN_SCOPE`，最后记录流转轨迹和结束节点收口。

```text
NodeExecutionCommand
  → resolveRuntime()          选择当前节点执行器
  → runtime.execute()         得到节点变化与 KernelSignal
  → applySignals()            移动、分叉、汇聚或生成 scope
  → recordNodeTransitions()   记录最终去向
  → schedule()                自动节点连续推进，直至等待点或深度上限
```

### 为什么自动链不是“每个节点一个请求”

审批后通常会连续经过网关、脚本或开始/结束节点。Kernel 将这条自动链放在一次调度中完成，减少 WAL 往返和中间不可见状态；同时用链深上限防止坏定义导致单个 worker 无限自旋。到达需要人/外部输入的节点时，链路停下并形成待办或激活意图。

### 网关、并行和 Join

并行网关会派生 Token；Join 以 `instanceId:joinNodeKey` 隔离半汇聚集合，避免两个实例的分支相互凑数。`DefaultRuntimeKernel` 还记录已完成 Join 和 fork group 信息，用于正确处理回签、重走和 `DROP_TERMINATED` 等分支退出情形。

---

## 七、并发模型：为什么同实例串行、跨实例并行

![并发与顺序边界](docs/architecture/diagrams/05-concurrency-ordering.svg)

`ShardWorkerPool` 不是“每个实例一个线程”。它将实例映射到固定数量的 `SerialShard`：每个 shard 是 FIFO 队列和一个 CAS 调度标志；实际工作由有限的共享 worker 线程池执行。

```text
instanceId
  → fmix64 / shard hash
  → SerialShard.queue.offer(command)
  → scheduled.compareAndSet(false, true)
  → shared worker 执行 drainOne
  → action.get() 执行 Kernel + durable commit
  → 若队列仍非空，继续调度 drain
```

这有三个关键结果：

- 相同 `instanceId` 总会落到同一 shard，因此保持 FIFO；
- 不同实例通常落到不同 shard，可由不同 worker 并行推进；
- 4096 个逻辑 shard 不等于 4096 个线程，空闲实例不占用线程和栈内存。

Worker 还有有界队列、实例连续执行配额、归属检查和指标。热点实例不会永久独占线程；非本节点归属的实例不会在错误节点被静默执行；队列满时应该以可重试的过载错误响应，而不是无限堆积内存。

### 什么可以跨线程/跨实例批量，什么不可以

| 可以考虑聚合 | 不能为了扩大批次而合并 |
| --- | --- |
| 多个已完成 Kernel 的 ChangeSet 的 WAL append | 同一实例未按序的状态推进 |
| WriteBuffer 中相互独立的落库变更 | 有严格顺序的审批、变量、网关到达 |
| MySQL Group Commit 中已领取 channel 的有限批次 | 将不同实例的业务语义强行塞进一个全局事务 |

真正的并发优化是在不穿透实例顺序边界的地方做聚合：WAL group commit、WriteBuffer、数据库批量 SQL。它不是把所有请求放进一个“大队列”。

---

## 八、持久化、一致性与查询可见性

![持久化与恢复数据流](docs/architecture/diagrams/03-persistence-dataflow.svg)

### 两种确认模式

`DurableCommitter` 提供两类提交语义：

| 模式 | 实现 | HTTP 成功表示什么 | 代价与用途 |
| --- | --- | --- | --- |
| 异步高吞吐 | `AsyncPipelineCommitter` | ChangeSet 已 WAL durable，可崩溃恢复 | MySQL 有短暂落后；适合吞吐优先路径 |
| MySQL 强一致 | `MySqlGroupCommitter` | 包含业务表、Execution、Outbox、checkpoint 的事务已提交 | 受远程 MySQL、多表事务和锁影响；适合强确认场景 |

`AsyncPipelineCommitter` 的关键约束是：**WAL Future 完成前，WriteBuffer 看不到 ChangeSet**。这样不会出现“数据库先被写、WAL 却失败，确认后没有恢复来源”的倒置。

```java
CompletableFuture<Long> walFuture = walDispatcher.submit(changeSet);
return walFuture.thenApply(lsn -> {
    writeBuffer.offer(changeSet); // 仅 WAL durable 后入队
    return lsn;
});
```

若 WriteBuffer 已满，不能把已 durable 的 ChangeSet 当失败丢弃；恢复程序仍可按 WAL 和 checkpoint 补刷。入口应通过背压指标提前限制请求，避免把恢复当正常流量处理手段。

### 为什么异步后用户仍能“立即看到”状态

异步落库意味着 MySQL 读取可能短暂滞后，但不等于 read-after-write 必然不一致：

- `RuntimeStateCache` 和 `NodeStateContainerManager` 保存已确认、未落库的运行态增量；
- `RuntimeQueryService` 为详情、状态、当前节点和变量提供强一致查询路径；
- 历史记录、聚合报表等可接受滞后的查询可直接读 MySQL；
- `RouteIndex`/Redis 保存任务到实例/节点/Token 的路由，减少审批请求回查数据库。

因此“异步”是**存储落后于可恢复内存态**，不是“调用方不知道结果”。接口必须标明选择哪种查询语义，不能让所有读取都默认查库，也不能让缓存变成唯一事实来源。

### MySQL Group Commit 的批次边界

`MySqlGroupCommitter` 按 channel 聚合 ChangeSet，并在同一分片/受控跨通道边界内调用 `StorageSink`。它的 ACK 不早于数据库事务提交。`CROSS_CHANNEL` 只在 Sink 支持真实跨分片事务、并通过 A/B 压测时使用；默认 `PER_CHANNEL` 不会无界扩大事务。

“一次 HTTP 调用带了多条操作”不等于数据库真实批量。必须从 JDBC `addBatch/executeBatch`、多行 SQL、数据库执行计划、实际 SQL 次数、事务提交数、WAL/Redo 和 IOPS 证明批量真的发生。

---

## 九、故障恢复：WAL 与数据库出现时间差怎么办

![崩溃恢复](docs/architecture/diagrams/06-crash-recovery.svg)

`RecoveryOrchestrator` 在启动时执行四步：

1. 从 `StorageSink` 读取每个 shard 的最后已落库 checkpoint；
2. 从 `WalRepository` 查询 checkpoint 之后未落库的 WAL 记录；
3. 将 ChangeSet 重新投入正常 `WriteBuffer` 批量路径；队列满时同步尝试 flush，仍失败则拒绝以不完整状态启动；
4. 从 `join_arrival` 表重建 Kernel 的 Join 半汇聚状态。

### 必须覆盖的崩溃窗口

| 崩溃时刻 | 恢复策略 |
| --- | --- |
| WAL 之前 | 请求没有 durable 确认；调用方按幂等 commandId 重试 |
| WAL durable 之后、DB 提交之前 | checkpoint 后 WAL 被重新投递，补写数据库 |
| DB 已提交、完成标记还未写 | 数据库写入按唯一 ID / LSN 幂等；Replay 不能重复产生任务或事件 |
| WAL 文件部分写入、校验失败、磁盘满 | 不能返回成功；隔离/告警，拒绝不完整启动 |
| 外部事件投递后进程崩溃 | 事件 ID 由消费方/回调方幂等，Outbox 重试不产生重复业务副作用 |

恢复不是“重放一次看看”。它要求 WAL Record 有唯一 ID、LSN、实例/分片标识、足够的 ChangeSet 内容和可判定顺序；存储写入、任务创建、变量更新、事件消费都必须具备幂等键。

---

## 十、性能设计、扩展方式与验证

### 性能原则不是口号

| 原则 | 在本项目中的落点 | 必须验证 |
| --- | --- | --- |
| 能不查库则不查 | 命令携带定义；RouteIndex/L1/Holder 优先 | DB QPS、索引命中率、回源次数 |
| 能复用则复用 | NodeType 共享 NodeRuntime；定义为不可变快照 | 对象数、GC、跨版本安全 |
| 能批量则真实批量 | WAL group commit、WriteBuffer、StorageSink | SQL 执行次数、提交次数、IOPS，不只看请求数 |
| 能异步则异步 | WAL durable 后异步落库/事件 | P95/P99、队列深度、恢复成本 |
| 能并行则并行 | 跨实例 shard 并行 | TPS、线程利用率、锁竞争、连接池等待 |
| 事务尽可能短 | 节点计算不包进 MySQL 事务 | 锁持有时间、死锁、事务耗时 |

### 新增节点类型：完整路径

新增节点不是只写一个 `NodeRuntime`。至少完成：

1. 在定义模型/DSL 中表达该节点配置；
2. 在编译期验证配置与图关系；
3. 在 `DefinitionScopedNodeRuntimeRouter` 固定映射该 `NodeType`；
4. 让 `NodeRuntime` 只返回 `NodeExecutionResult` 与 `KernelSignal`，不直接写库；
5. 确保必要状态进入 ChangeSet，StorageSink 可以持久化；
6. 编写正常流转、并发命令、重复命令、WAL replay 与异常路径测试。

### 新增缓存或异步处理：先回答四个问题

1. 权威数据仍在哪里？缓存丢失后如何重建？
2. 成功确认发生在哪一步？这个确认经得起 JVM/主机宕机吗？
3. 重试会不会重复创建任务、重复调用外部系统或倒退状态？
4. 该优化减少了哪一层成本，如何用指标证明？

如果回答不了，保持现有稳定实现比引入“看似更快”的复杂度更安全。

### 最小压测矩阵

| 场景 | 重点指标 | 用来判断什么 |
| --- | --- | --- |
| 本地 WAL append | records/s、flush 次数、fsync 延迟 | WAL 自身上限与批次策略 |
| 应用 group commit | TPS、WAL wait、线程/队列 | 应用编排开销 |
| HTTP ASYNC | TPS、P50/P95/P99、WriteBuffer 深度 | 路由/Worker/Kernel/HTTP 是否成为瓶颈 |
| MySQL 强一致 | TPS、事务耗时、SQL 数、连接池等待 | 远程多表事务成本 |
| 崩溃注入 | 丢失/重复数、恢复时间、checkpoint 进度 | ACK 与 replay 是否正确 |

每次优化都要比较优化前后：TPS、吞吐、P50/P95/P99、CPU、内存、GC、数据库 QPS、真实 SQL 数、事务数、WAL flush、IOPS、网络、队列长度和锁竞争。没有可观测收益，就不能称为完成。

---

## 十一、代码地图与阅读顺序

建议不要从 Controller 一路往下盲读，而按下面顺序建立模型：

1. `definition/compiler/JsonDefinitionCompiler`：先理解定义如何成为 `CompiledDefinition`；
2. `runtime/node/NodeExecutionCommand` 与 `NodeRuntime`：理解节点执行的输入输出边界；
3. `runtime/kernel/DefaultRuntimeKernel`：理解信号如何移动/分叉/汇聚 Token；
4. `runtime/worker/ShardWorkerPool`：理解实例内顺序怎样落地；
5. `resolver/DefaultCommandResolver`：理解审批命令如何补全路由；
6. `instance/WorkflowInstanceService`：理解启动如何合并为一个 ChangeSet；
7. `writebuffer/AsyncPipelineCommitter`、`MySqlGroupCommitter`、`WriteBuffer`：理解两种确认模式和批次；
8. `recovery/RecoveryOrchestrator`：最后用恢复流程验证对前面所有边界的理解。

| 领域 | 关键类 |
| --- | --- |
| 对外接口 | `WorkflowInstanceController`、`ApprovalController`、`TaskQueryController` |
| 定义与注册 | `JsonDefinitionCompiler`、`CompilerPipeline`、`CompiledDefinition`、`ProcessDefinitionRegistry` |
| 路由与幂等 | `DefaultCommandResolver`、`RouteIndex`、`IdempotencyGuard` |
| 顺序执行 | `ShardWorkerPool`、`KernelCommandSubmitter` |
| 核心推进 | `DefaultRuntimeKernel`、`ExecutionManager`、`DefinitionScopedNodeRuntimeRouter` |
| 节点行为 | `ApprovalNodeRuntime`、`GatewayNodeRuntime`、`SubProcessNodeRuntime`、`MultiInstanceNodeRuntime` |
| 一致性与查询 | `RuntimeStateCache`、`NodeStateContainerManager`、`RuntimeQueryService` |
| 持久化与恢复 | `WalGroupCommitDispatcher`、`AsyncPipelineCommitter`、`MySqlGroupCommitter`、`WriteBuffer`、`MyBatisStorageSink`、`RecoveryOrchestrator` |

配套的包索引见 [代码证据与索引](docs/architecture/code-evidence.md)，更细的专题说明见 [架构总览](docs/architecture/overview.md)、[业务流程](docs/architecture/business-flows.md) 和 [运行时与一致性](docs/architecture/runtime-and-consistency.md)。

---

## 十二、运行、接口与文档入口

### 本地依赖

- JDK 21
- Maven 3.9+
- MySQL 8
- Redis（启用跨节点路由、幂等或共享热点状态时）

```bash
./mvnw test
./mvnw spring-boot:run
```

运行前检查 `src/main/resources/application.yml` 中的数据源、WAL、WriteBuffer、worker、连接池和 `workflow.async-start-bypass-worker` 配置。不要直接把压测 batch/线程参数复制到生产；应先按业务一致性级别、机器资源和数据库能力重新压测。

### 常用接口

| 接口 | 用途 | 关键语义 |
| --- | --- | --- |
| `POST /api/v1/instances/start` | 发起流程 | 启动到首个等待点；可选择启动快路径 |
| `POST /api/v1/tasks/{taskId}/approve` | 审批 | 幂等、按任务补全路由、进入实例 shard |
| `POST /api/v1/tasks/{taskId}/reject` | 驳回 | 同审批顺序边界 |
| `GET /api/v1/instances/{id}` | 实例详情 | 强一致运行态查询 |
| `GET /api/v1/instances/{id}/status` | 实例状态 | 强一致运行态查询 |
| `GET /api/v1/instances/{id}/current-nodes` | 当前活动节点 | 强一致运行态查询 |
| `GET /api/v1/instances/{id}/records` | 历史流转 | 可接受异步落库窗口的查询 |

### 进一步阅读

| 主题 | 文档 |
| --- | --- |
| 多节点职责与部署 | [多节点部署](docs/multi-node-deployment.md) |
| 压测口径、基线与结果 | [性能测试](docs/performance-test.md) |
| 测试范围 | [测试计划](docs/test-plan.md) |
| 上线验收 | [生产验收](docs/production-acceptance.md) |
| 故障操作 | [生产运行手册](docs/production-runbook.md) |
| 重组前文档备份 | [归档说明](docs/archive/2026-10-22-pre-restructure/MANIFEST.md) |

---

### 设计底线

任何性能优化、缓存、异步化、批处理、线程模型或 WAL 调整，都必须同时满足：业务语义不变、已确认数据可恢复、重试不产生重复业务效果、同实例顺序不被破坏，并能用真实压测证明 TPS/吞吐提升或延迟/资源开销下降。无法证明安全和收益的改造，应保持原实现。
