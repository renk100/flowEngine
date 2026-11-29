# 下一代流程引擎架构设计

本文档描述流程引擎从当前 Node-centric MVP 演进到企业级 Runtime Kernel 的目标架构。核心方向是把运行时对象从节点状态提升为三层 Runtime，并把流程定义编译为不可变执行图，避免 BPMN 复杂性泄漏到 `NodeState` 和 `Planner`。

> 实现边界：本文同时描述当前实现和长期目标。当前代码使用本地分片文件作为 WAL，MySQL `pending_change` 只保存 Snowflake LSN 镜像和刷盘状态；静态取模分片、本地 Worker、有限循环与 Scope 父子完成事件已接入。Runtime Kernel 仍按本地 WAL fsync 确认，独立日志集群、多级缓存和无感热扩缩容不属于本项目当前交付范围。

## 1. 核心结论

下一代架构不应直接复制 Camunda / Flowable 的 `ExecutionEntity`、`PvmExecution` 等历史模型，而应采用更适合高吞吐分布式系统的 Actor + WAL + ChangeSet + Execution Runtime 模型。

系统应围绕四个基础能力重构：

1. `Execution Runtime`：以 Token / Scope 为核心承载并行、汇聚、子流程和多实例。
2. `Workflow Compiler`：把 DSL / BPMN 编译为不可变执行图和表达式 IR。
3. `Runtime Kernel`：统一负责调度、静态取模分片、恢复、快照、WAL、缓存和指标；不依赖外部租约服务。
4. `State Cache`：使用 L1 / L2 / L3 / L4 多级状态恢复链路，避免全量 Replay。

## 2. 三层 Runtime

### 2.1 Workflow Runtime

`WorkflowRuntime` 管理一个流程实例的全局生命周期。一个流程实例永远只有一个 Workflow Runtime。

建议字段：

```java
/**
 * 流程实例运行时根对象。
 *
 * 依赖说明：
 * - 只依赖不可变流程定义版本和运行时上下文。
 * - 不直接持有节点执行逻辑。
 */
public record WorkflowRuntime(
        long instanceId,
        int definitionVersion,
        long rootExecutionId,
        Map<String, Object> variables,
        Map<String, Object> globalContext,
        WorkflowStatus status) {
}
```

生命周期：

```text
Start -> Running -> Completed
                 \-> Canceled
```

职责边界：

- 管理流程实例 ID、定义版本、全局变量和实例状态。
- 作为 Execution Tree 的根上下文。
- 不处理具体节点执行、网关判定、Join 计数或任务状态。

### 2.2 Execution Runtime

`ExecutionRuntime` 是流程运行时最核心的对象，本质上是 Token / Actor。每一个并行分支、子流程 Scope、多实例实例都可以拥有独立 Execution。

建议字段：

```java
/**
 * Token / Actor 级运行时状态。
 *
 * 依赖说明：
 * - 依赖不可变 ExecutionGraph 定位当前节点和跳转表。
 * - 依赖 Runtime Kernel 完成调度、恢复和持久化。
 * - 不依赖 Node Runtime 的内部任务实现。
 */
public record ExecutionRuntime(
        long executionId,
        Long parentExecutionId,
        List<Long> childExecutionIds,
        String currentNodeKey,
        TokenState tokenState,
        ScopeState scope,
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
Execution(root)
  -> NodeA
  -> ParallelGateway
      -> Execution(branch-1)
      -> Execution(branch-2)
  -> JoinGateway
      -> Execution(merged)
```

### 2.3 Node Runtime

`NodeRuntime` 只负责节点内部行为，永远不知道 Workflow、Token、SubProcess 或全局调度细节。

建议组成：

```text
NodeRuntime
  - NodeState
  - Rule Engine
  - Intent Builder
  - Execution Planner
  - Conflict Resolver
  - Executor
  - Capability[]
```

职责边界：

- 根据节点类型处理本地状态，例如审批任务、脚本、服务任务、人工任务。
- 把输入事件转换为 `Intent`。
- 由 Executor 生成 `ChangeSet`。
- 执行能力扩展，例如 Timer、Listener、Permission、Retry、Compensation。
- 不知道 Token，也不直接决定 Fork / Join / Scope 生命周期。

## 3. Runtime Kernel

`Runtime Kernel` 是下一代架构缺失的中心层。它位于 Workflow Runtime 与 Node Runtime 之间，负责所有跨节点、跨执行、跨分片的运行时能力。

```text
Workflow Runtime
        |
Runtime Kernel
        |
Execution Runtime
        |
Node Runtime
```

Kernel 模块划分：

| 模块 | 职责 |
| --- | --- |
| Scheduler | 按静态取模分片、优先级和背压调度 Execution Actor |
| Ownership | 根据 `nodeId/nodeCount` 计算分片归属，使用 MySQL CAS 防止旧节点覆盖 |
| Shard Router | 根据 instanceId / executionId 定位 Worker |
| Execution Manager | 创建、挂起、合并和终止 Execution Runtime |
| Snapshot Manager | 定期生成 Workflow / Execution / Node 状态快照 |
| Recovery Manager | 使用 Snapshot + Replay 恢复运行态 |
| WAL Dispatcher | 追加 ChangeSet 并分配 LSN |
| Cache Manager | 管理 L1 / L2 / L3 / L4 多级状态缓存 |
| Metrics | 暴露调度延迟、WAL 延迟、恢复耗时和队列深度 |

Node Runtime 对 Kernel 只暴露一个窄接口：

```java
/**
 * 节点运行时执行接口。
 *
 * 依赖说明：
 * - 输入由 Runtime Kernel 提供。
 * - 输出必须是确定性的 ChangeSet 和后续调度信号。
 */
public interface NodeRuntime {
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

## 5. 多级 Runtime Cache

当前 Hot / Cold 缓存不足以支撑快速恢复。目标缓存层级：

```text
L1 Worker Heap
  最近活跃 Workflow / Execution / Node 状态，例如 50,000 个热点对象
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
Recovered Runtime
```

目标是不再从实例起点全量 Replay，而是通过快照把恢复复杂度从 `O(total_lsn)` 降到 `O(delta_lsn)`。

## 6. 目标执行数据流

```mermaid
flowchart TB
    DEF[Workflow Definition] --> COMP[Workflow Compiler]
    COMP --> GRAPH[Immutable Execution Graph]
    COMP --> EXPR[Expression IR]
    GRAPH --> KERNEL[Runtime Kernel]
    EXPR --> KERNEL

    subgraph Kernel[Runtime Kernel]
        OWNERSHIP[Modulo Ownership]
        SCHED[Scheduler]
        REC[Recovery]
        SNAP[Snapshot]
        METRICS[Metrics]
        EXECM[Execution Manager]
        CACHE[Cache]
        WAL[WAL]
        DISP[Dispatcher]
    end

    KERNEL --> EXEC[Execution Runtime<br/>Token / Scope / Join / Fork]
    EXEC --> NODE[Node Runtime<br/>Planner / Executor / Capability / NodeState]
    NODE --> CS[ChangeSet]
    CS --> GC[WAL Group Commit]
    GC --> WB[WriteBuffer / StorageSink]
    WB --> DB[(MySQL / TiDB / OceanBase)]
```

执行顺序：

1. Compiler 产出不可变 `ExecutionGraph`、`ExpressionIR` 和 `CapabilityTable`。
2. Workflow start 创建 `WorkflowRuntime` 和 root `ExecutionRuntime`。
3. Kernel Scheduler 分派 Execution Actor。
4. Execution Runtime 根据当前节点调用 Node Runtime。
5. Node Runtime 执行本地节点逻辑并返回 `ChangeSet`。
6. Kernel 将 `ChangeSet` 写入 WAL，得到 LSN。
7. Snapshot Manager 根据 LSN 策略生成快照。
8. WriteBuffer 异步批量落库。
9. Recovery 使用 Snapshot + Replay 恢复 Workflow / Execution / Node 状态。

## 7. 从当前 MVP 到目标架构的演进顺序

### Phase 1：明确模型边界

- 新增 `WorkflowRuntime`、`ExecutionRuntime`、`NodeRuntime` 的模型包和接口。
- 保留现有 `NodeState`，但把它降级为 Node Runtime 内部状态。
- 将 `Worker` 重命名或封装为 `RuntimeKernelWorker`，职责变为调度 Execution。

### Phase 2：引入 Execution Runtime

- 新增 execution 表和 Execution WAL 事件。
- 将跨节点激活从 `ActivateNodeCommand` 演进为 Execution Actor 调度事件。
- 将 Parallel Gateway / Join Gateway 的状态放入 Execution Runtime，而不是 NodeState。

### Phase 3：重写 Compiler

- 将 `JsonDefinitionCompiler` 拆为 Parse、Normalize、Semantic、Optimize、Emit 阶段。
- 引入 JumpTable、JoinDependency、ExpressionIR、CapabilityTable。
- 对编译产物做版本化和不可变缓存。

### Phase 4：Runtime Kernel 化

- 将 Scheduler、静态 Ownership、Shard、Recovery、Snapshot、WAL、Dispatcher 收敛到 Kernel 包。
- Node Runtime 只保留 `execute()` 输入输出契约。
- 后续 Saga、Compensation、Retry、Transaction 通过 Kernel + Capability 组合实现。

### Phase 5：多级缓存与快照恢复

- L1 保留 Worker Heap 热点状态。
- L2 接 Redis / MemoryDB 保存共享运行态索引。
- L3 增加 Snapshot 表和快照压缩格式。
- L4 保留 WAL Replay，但只回放快照之后的增量日志。

## 8. 关键不变量

- Workflow Runtime 一实例一个。
- Execution Runtime 是 Token / Actor，是并行、汇聚、子流程和多实例的唯一承载点。
- Node Runtime 不知道 Workflow、Token、SubProcess。
- Compiler 负责把运行期分支判断尽量提前到编译期。
- Runtime Kernel 负责所有跨节点能力，Node Runtime 只负责节点内部执行。
- ChangeSet 必须确定、可重放、可幂等应用。
- WAL 是事实来源，Snapshot 是恢复加速结构，不替代 WAL。
