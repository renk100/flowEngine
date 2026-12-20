# 下一代流程引擎架构设计

本文档描述流程引擎从当前 Node-centric MVP 演进到企业级 Workflow Kernel 的目标架构。核心方向是把运行时对象从节点状态提升为 Workflow Instance / ExecutionToken / NodeState 三层运行期模型，并把流程定义编译为不可变执行图，避免 BPMN 复杂性泄漏到 `NodeState` 和 `Planner`。

> 实现边界：本文同时描述当前实现和长期目标。当前代码使用本地分片文件作为 WAL，MySQL `pending_change` 只保存 Snowflake LSN 镜像和刷盘状态；静态取模分片、本地 Worker、有限循环与 Scope 父子完成事件已接入。Workflow Kernel 仍按本地 WAL fsync 确认，独立日志集群、多级缓存和无感热扩缩容不属于本项目当前交付范围。

## 1. 核心结论

下一代架构不应直接复制 Camunda / Flowable 的 `ExecutionEntity`、`PvmExecution` 等历史模型，而应采用更适合高吞吐分布式系统的 Actor + WAL + ChangeSet + Execution Token 模型。

系统应围绕四个基础能力重构：

1. `Execution Token`：以 Token / Scope 为核心承载并行、汇聚、子流程和多实例。
2. `Workflow Compiler`：把 DSL / BPMN 编译为不可变执行图和表达式 IR。
3. `Workflow Kernel`：统一负责调度、静态取模分片、恢复、快照、WAL、缓存和指标；不依赖外部租约服务。
4. `State Cache`：使用 L1 / L2 / L3 / L4 多级状态恢复链路，避免全量 Replay。

## 2. Workflow Instance / ExecutionToken / NodeState 三层运行期模型

### 2.1 Workflow Instance

流程实例的全局状态当前保存在 `process_instance` 表，由 `WorkflowInstanceService`（命令侧）和
`InstanceQueryService`（查询侧）管理；主链路不再维护独立的 `Workflow Instance` record，避免与
`ExecutionToken` 的 Token 树形成两份事实来源。

实例级状态：`RUNNING / COMPLETED / TERMINATED / CANCELED / REJECTED`（数据库编码见 `InstanceStatusCodec`）。

职责边界：

- 管理流程实例 ID、定义版本、全局变量和实例状态。
- 作为 Execution Token 树的根上下文。
- 不处理具体节点执行、网关判定、Join 计数或任务状态。

### 2.2 Execution Token

`ExecutionToken` 是流程运行时最核心的对象，本质上是 Token / Actor。每一个并行分支、子流程 Scope、多实例实例都可以拥有独立 Token。

建议字段：

```java
/**
 * Token / Actor 级运行时状态。
 *
 * 依赖说明：
 * - 依赖不可变 ExecutionGraph 定位当前节点和跳转表。
 * - 依赖 Workflow Kernel 完成调度、恢复和持久化。
 * - 不依赖 Node Executor 的内部任务实现。
 */
public record ExecutionToken(
        long tokenId,
        Long parentTokenId,
        List<Long> childTokenIds,
        String currentNodeKey,
        TokenState tokenState,
        ScopeType scopeType,
        int joinCounter,
        int loopCounter) {
}
```

职责边界：

- 表达 Token 在执行图上的当前位置。
- 管理 Fork / Join / SubProcess / MultiInstance 的运行态关系。
- 持有 Join 依赖、循环次数、Scope 生命周期等 BPMN 复杂状态。
- 作为 Actor 接收 Kernel 调度事件并推进到下一个节点。
- 不关心节点内部任务如何审批、脚本如何执行、服务任务如何调用。

示例：

```text
Token(root)
  -> NodeA
  -> ParallelGateway
      -> Token(branch-1)
      -> Token(branch-2)
  -> JoinGateway
      -> Token(merged)
```

### 2.3 Node Executor

`NodeExecutor` 只负责节点内部行为，永远不知道 Workflow、Token、SubProcess 或全局调度细节。

建议组成：

```text
NodeExecutor
  - NodeState
  - Rule Engine
  - PlannedAction Builder
  - Node Action Planner
  - Conflict Resolver
  - PlannedActionApplier
  - Capability[]
```

职责边界：

- 根据节点类型处理本地状态，例如审批任务、脚本、服务任务、人工任务。
- 把输入事件转换为 `PlannedAction`。
- 由 PlannedActionApplier 生成 `ChangeSet`。
- 执行能力扩展，例如 Timer、Listener、Permission、Retry、Compensation。
- 不知道 Token，也不直接决定 Fork / Join / Scope 生命周期。

## 3. Workflow Kernel

`Workflow Kernel` 是下一代架构缺失的中心层。它位于 Workflow Instance 层 与 Node Executor 之间，负责所有跨节点、跨执行、跨分片的运行时能力。

```text
Workflow Instance 层
        |
Workflow Kernel
        |
Execution Token
        |
Node Executor
```

Kernel 模块划分：

| 模块 | 职责 |
| --- | --- |
| Scheduler | 按静态取模分片、优先级和背压调度 Token Actor |
| Ownership | 根据 `nodeId/nodeCount` 计算分片归属，使用 MySQL CAS 防止旧节点覆盖 |
| Shard Router | 根据 instanceId / tokenId 定位 Worker |
| Execution Token Manager | 创建、挂起、合并和终止 Execution Token |
| Snapshot Manager | 定期生成 Workflow Instance / ExecutionToken / NodeState 状态快照 |
| Recovery Manager | 使用 Snapshot + Replay 恢复运行态 |
| WAL Dispatcher | 追加 ChangeSet 并分配 LSN |
| Cache Manager | 管理 L1 / L2 / L3 / L4 多级状态缓存 |
| Metrics | 暴露调度延迟、WAL 延迟、恢复耗时和队列深度 |

Node Executor 对 Kernel 只暴露一个窄接口：

```java
/**
 * 节点执行器执行接口。
 *
 * 依赖说明：
 * - 输入由 Workflow Kernel 提供。
 * - 输出必须是确定性的 ChangeSet 和后续调度信号。
 */
public interface NodeExecutor {
    NodeExecutionResult execute(NodeExecutionCommand command);
}
```

这样 Saga、Compensation、Retry、Transaction、Timeout、Listener 都可以在 Kernel 和 Capability 层扩展，而不是不断修改 NodeState。

## 4. Workflow Compiler

Compiler 应从当前的浅层 JSON 校验升级为类似数据库 Compiler 的多阶段流水线。

```text
XML / JSON / BPMN
        |
AST
        |
Normalize
        |
Semantic Check
        |
Graph Optimize
        |
ExecutionGraph
        |
Immutable Binary
```

建议编译阶段：

1. Parse：解析 XML / JSON / BPMN 为 AST。
2. Normalize：归一化隐式开始节点、结束节点、默认流转和扩展属性。
3. Semantic Check：检查节点类型、边、作用域、变量引用、权限引用和事件定义。
4. Loop Detection：识别合法循环和非法死循环，生成 loop guard。
5. Dead Node Remove：移除不可达且无副作用的死节点。
6. Reachability Analysis：确认开始节点可达终态，并标注异常不可达路径。
7. Join Dependency：为 Join Gateway 预计算依赖集合和等待条件。
8. Gateway Compile：把网关条件编译成 JumpTable，运行期只做表驱动跳转。
9. Expression Compile：把表达式编译成 AST / Bytecode / Lambda，运行期直接 `invoke()`。
10. Capability Compile：把 Timer、Listener、Permission、Retry、Compensation 编译成 `Capability[]`。
11. Binary Emit：输出不可变执行图、表达式 IR 和能力表，按定义版本缓存。

网关运行时目标：

```text
GatewayEvent + VariableFrame -> JumpTable.invoke() -> NextNodeKey
```

运行期不再在 Planner 内写大量 `if / else`。

## 5. 多级状态缓存

当前 Hot / Cold 缓存不足以支撑快速恢复。目标缓存层级：

```text
L1 Worker Heap
  最近活跃 Workflow Instance / ExecutionToken / NodeState，例如 50,000 个热点对象
        |
L2 Shared Memory / Redis / MemoryDB
  跨 Worker 或跨进程共享的近实时状态
        |
L3 Snapshot
  每 100 LSN 或按时间窗口生成一次快照
        |
L4 Replay
  本地 WAL 顺序重放，pending_change 仅作镜像
```

恢复路径：

```text
Load Snapshot
      +
Replay(snapshotLsn, targetLsn]
      =
Recovered State
```

目标是不再从实例起点全量 Replay，而是通过快照把恢复复杂度从 `O(total_lsn)` 降到 `O(delta_lsn)`。

## 6. 目标执行数据流

```mermaid
flowchart TB
    DEF[Workflow Definition] --> COMP[Workflow Compiler]
    COMP --> GRAPH[Immutable Execution Graph]
    COMP --> EXPR[Expression IR]
    GRAPH --> KERNEL[Workflow Kernel]
    EXPR --> KERNEL

    subgraph Kernel[Workflow Kernel]
        OWNERSHIP[Modulo Ownership]
        SCHED[Scheduler]
        REC[Recovery]
        SNAP[Snapshot]
        METRICS[Metrics]
        EXECM[Execution Token Manager]
        CACHE[Cache]
        WAL[WAL]
        DISP[Dispatcher]
    end

    KERNEL --> EXEC[Execution Token<br/>Token / Scope / Join / Fork]
    EXEC --> NODE[Node Executor<br/>Planner / PlannedActionApplier / Capability / NodeState]
    NODE --> CS[ChangeSet]
    CS --> GC[WAL Group Commit]
    GC --> WB[WriteBuffer / StorageSink]
    WB --> DB[(MySQL / TiDB / OceanBase)]
```

执行顺序：

1. Compiler 产出不可变 `ExecutionGraph`、`ExpressionIR` 和 `CapabilityTable`。
2. Workflow start 创建 `Workflow Instance` 和 root `ExecutionToken`。
3. Kernel Scheduler 分派 Token Actor。
4. ExecutionToken 根据当前节点调用 NodeExecutor。
5. Node Executor 执行本地节点逻辑并返回 `ChangeSet`。
6. Kernel 将 `ChangeSet` 写入 WAL，得到 LSN。
7. Snapshot Manager 根据 LSN 策略生成快照。
8. WriteBuffer 异步批量落库。
9. Recovery 使用 Snapshot + Replay 恢复 Workflow Instance / ExecutionToken / NodeState 状态。

## 7. 从当前 MVP 到目标架构的演进顺序

### Phase 1：明确模型边界

- 新增 `Workflow Instance`、`ExecutionToken`、`NodeExecutor` 的模型包和接口。
- 保留现有 `NodeState`，但把它降级为 Node Executor 内部状态。
- 将 `Worker` 重命名或封装为 `WorkflowKernelWorker`，职责变为调度 Token。

### Phase 2：引入 Execution Token

- 新增 execution_token 表和 Token WAL 事件。
- 将跨节点激活从 `NodeActivationRecord` 演进为 Token Actor 调度事件。
- 将 Parallel Gateway / Join Gateway 的状态放入 Execution Token，而不是 NodeState。

### Phase 3：重写 Compiler

- 将 `JsonDefinitionCompiler` 拆为 Parse、Normalize、Semantic、Optimize、Emit 阶段。
- 引入 JumpTable、JoinDependency、ExpressionIR、CapabilityTable。
- 对编译产物做版本化和不可变缓存。

### Phase 4：Workflow Kernel 化

- 将 Scheduler、静态 Ownership、Shard、Recovery、Snapshot、WAL、Dispatcher 收敛到 Kernel 包。
- Node Executor 只保留 `execute()` 输入输出契约。
- 后续 Saga、Compensation、Retry、Transaction 通过 Kernel + Capability 组合实现。

### Phase 5：多级缓存与快照恢复

- L1 保留 Worker Heap 热点状态。
- L2 接 Redis / MemoryDB 保存共享运行态索引。
- L3 增加 Snapshot 表和快照压缩格式。
- L4 保留 WAL Replay，但只回放快照之后的增量日志。

## 8. 关键不变量

- Workflow Instance 层 一实例一个。
- Execution Token 是 Token / Actor，是并行、汇聚、子流程和多实例的唯一承载点。
- Node Executor 不知道 Workflow、Token、SubProcess。
- Compiler 负责把运行期分支判断尽量提前到编译期。
- Workflow Kernel 负责所有跨节点能力，Node Executor 只负责节点内部执行。
- ChangeSet 必须确定、可重放、可幂等应用。
- WAL 是事实来源，Snapshot 是恢复加速结构，不替代 WAL。
