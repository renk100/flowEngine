# flowEngine 架构与请求流程（新人导读 + 进阶剖析）

> 这份文档不要求你先懂流程引擎。前半部分用类比把概念讲透，后半部分进入内核、并发与故障恢复。
> 配 **9 张可交互图**（HTML，支持缩放/拖动/明暗主题/搜索/聚焦）。图里的组件名、方法名、状态值都来自
> 当前源码（`src/main/java/com/workflow/...`），不是示意图。

---

## 0. 先选一条阅读路线

| 你是 | 建议顺序 | 目标 |
|---|---|---|
| **第一次接触这个项目** | §1 五个核心概念 → **§1.6 类名词典** → §2 系统分层 → §3 一次请求的旅程 → §4 发起流程 | 能说清"一个审批请求从进来到落库经历了什么" |
| **要上手改业务** | §5 七类操作 → §6 签核策略 → §12 状态机 | 能定位"某个操作改了哪些状态、发什么信号" |
| **要改内核/排查线上问题** | §7 内核原理 → §8 路由策略 → §9 持久化与恢复 → §10 并发模型 → §13 性能与架构 → §14 不变量与坑 | 能解释死锁、丢状态、重复执行、恢复不一致的成因 |
| **面试/评审准备** | §16 自测题 | 用问题检验自己是否真的理解 |

> 图索引见文末 §18。所有图都放在 `diagrams/`，specs 在 `specs/`（改图先改 spec）。

---

## 1. 五个核心概念（看懂后面所有图的前提）

### 1.1 Command：一张"操作申请单"

一次 HTTP 请求最终会被翻译成一个不可变的 `Command`：

```java
Command {
  commandId      // 全局唯一，用于幂等
  action         // APPROVE / REJECT / TRANSFER / ADD_SIGN / REJECT_TO_NODE / JUMP_TO_NODE / WITHDRAW
  taskId         // 针对哪个待办任务
  targetNodeDefKey // 退回/跳审的目标节点
  operatorId
  extra          // 变量、加签位置、超时策略等
}
```

**新手注意**：`Command` 只描述"想做什么"，不描述"现在在哪"。后者由补全阶段填进 `instanceId` / `nodeId`。

### 1.2 ExecutionToken：流程里的"光标"

`ExecutionToken` 是流程图上的一枚光标（Token）：

```
tokenId      这枚光标的唯一 ID
currentNodeKey   现在停在哪个节点
parentTokenId 从哪枚光标派生（并行/子流程）
childTokenIds 派生了哪些子光标
tokenState       ACTIVE / WAITING / JOINING / COMPLETED / CANCELED
scopeType        ROOT / SUB_PROCESS / MULTI_INSTANCE
processDefId + definitionVersion  绑定哪个版本的流程定义
```

**关键直觉**：
- 串行流程 = 一枚光标向前走。
- 并行网关 = 一枚光标 fork 成多枚，各自走。
- 汇聚网关 = 多枚光标到齐后合并成一枚。
- 子流程 = 开一个子作用域，父光标挂起等子光标完成。
- **每枚光标的 `tokenState` 各自独立**：同实例下可以同时有 `ACTIVE` + `WAITING` + `COMPLETED`；
  实例状态是汇总结果（详见 §12.2）。

**新手最容易混的两组 ID**：

| ID | 含义 | 何时生成 |
|---|---|---|
| `instanceId` | 一个流程实例（业务单） | 发起流程时 |
| `tokenId` | 实例内的一枚 Token | 发起、fork、spawn 时 |
| `nodeId` | 节点聚合 ID（`node_aggregate` 主键） | 节点首次激活时 |

> 同一实例可以有多个 `tokenId`（并行分支），但只有一枚 ROOT Token。

### 1.3 ChangeSet：一批变更的"原子信封"

节点执行器**不直接写数据库**。它把本轮所有变更装进一个 `ChangeSet`：

```
任务变更（新建/状态流转）
节点状态变更（PENDING→APPROVED）
实例状态变更（RUNNING→COMPLETED）
流程变量变更
审计日志
事件 Outbox（NODE_STARTED / TASKS_CREATED / SUB_PROCESS_COMPLETED…）
Token 快照（ExecutionToken 树）
Join 到达/清理记录
```

**为什么要信封**：一个审批动作可能同时"改任务 + 改节点 + 改实例 + 写变量 + 发事件"。
如果分开写库，中间崩溃就会出现"任务通过了但节点没通过"的脏状态。装进一个信封，要么全成，要么全不成。

### 1.4 WAL：先记账，再答应

这是整个系统最重要的设计。命令执行的顺序是：

```
1. 在内存里算出 ChangeSet
2. 把 ChangeSet 追加到 WAL 并 fsync      ← 唯一 ACK 等待点
3. 返回 HTTP 200
4. 异步把 ChangeSet 刷进 MySQL（WriteBuffer）
```

**新手类比**：银行柜员先在流水账本上记一笔并签字（WAL），再告诉你"办好了"。
之后把明细录入电脑系统（MySQL）可以慢一点；就算电脑系统宕机，账本还在，可以重放。

**推论**：
- 客户端收到 200 = 数据一定不会丢（已 durable）。
- MySQL 里查不到刚提交的数据是**正常**的（还在异步队列里），强一致查询会叠加内存/待落库视图。
- 落库失败不会影响已返回的 ACK；失败进入死信/隔离，由恢复或人工处理。

### 1.5 CompiledDefinition：不可变的"执行蓝图"

流程定义（JSON）在**部署时**被编译成 `CompiledDefinition`：

```
ExecutionGraph   节点元数据（类型、签核策略、处理人、链深、超时）
RouteTable       出线决策表（nodeKey → List<Edge>）
JoinDependency   汇聚依赖（入边数、joinMode）
CapabilityTable  节点能力（允许哪些操作）
implicitEndKey   隐式 END
```

**为什么强调不可变**：同一个 `CompiledDefinition` 会被成百上千个实例共享。
如果运行期能改它，就会出现"实例 A 改了定义，实例 B 跟着变"的灾难。所以全字段 `record` + `List.copyOf` / `Map.copyOf`。

### 1.6 类名词典：先把 "runtime / token / executor" 这几个词分清

第一次读代码最容易卡住的不是逻辑，而是**命名**。这里先给结论：

| 名字 | 准确含义 | **不是**什么 |
|---|---|---|
| 包 `com.workflow.runtime` | 运行期引擎所在包（kernel / node / route / state / worker / token） | 不是某个类，也不对应一个对象 |
| `ExecutionToken` | **一枚 Token 的不可变状态快照**（record：光标在哪、父是谁、什么状态） | 不是执行器，也不是整条流程实例 |
| `NodeExecutor` | 节点**行为**接口（`execute()`） | 不是数据；实现类都以 `NodeExecutor` 结尾 |
| `PlannedAction` | Planner 产出的内存动作（record） | 不是持久化的 `ActivationIntent` |
| `ActivationIntent` | 异步续跑的**持久化锚点**（`activation_intent` 表） | 不是内存里的 `PlannedAction` |
| `PendingChangeStore` | **已 ACK、还没落 MySQL 的 ChangeSet** | 不是 Token 缓存（Token 缓存是 `ExecutionTokenCache`） |
| `ExecutionTokenCache` | Token 快照的进程内 L1 缓存（Caffeine） | 不是"运行期状态"的全部，也不保证一定命中 |
| `StoredExecutionToken` | Token 快照 + `instanceId` + `lastAppliedLsn` 的持久化包装 | 不是新的领域状态 |
| `ExecutionTokenManager` | Token 树的生命周期操作者（start/fork/move/merge/spawn） | 不是数据载体 |

> **命名规律**：后缀直接说明角色，不再用 `Runtime` 同时表示"数据"和"执行器"。
>
> | 后缀 / 形态 | 例子 | 含义 |
> |---|---|---|
> | `record` | `ExecutionToken`、`PlannedAction`、`NodeExecutionResult` | 不可变数据/状态快照 |
> | `*Executor`，核心方法是 `execute()` | `NodeExecutor`、`ApprovalNodeExecutor`、`GatewayNodeExecutor`、`SerialShardExecutor`… | 有行为的执行器（不是数据） |
> | `*Manager` | `ExecutionTokenManager` | 生命周期操作者 |
> | `*Applier` | `PlannedActionApplier`、`DefaultPlannedActionApplier` | 把 `PlannedAction` 落成 `ChangeSet` |
> | `*Repository` / `*Mapper` / `*Entity` | `ExecutionTokenRepository`、`ExecutionTokenMapper`、`ExecutionTokenEntity` | 持久化边界 |
> | `*Cache` / `*Holder` | `ExecutionTokenCache`、`NodeStateHolder` | 只是加速，丢了能重建 |
> | `*Store` | `PendingChangeStore` | 待落库视图 |
>
> 判断一个类能不能丢：**Cache/Holder 丢了能重建，Repository/WAL 丢了就是事故。**
> `Runtime` 现在只作为包名和"运行期层"这一概念存在，不再出现在领域类名里。

#### 一个实例在内存里到底有哪些对象

```
process_instance（MySQL 一行）            实例元数据 + 实例状态
  │
  ├─ ExecutionToken（record，1..N 枚）    Token 树：根 Token + fork 子 Token + 子流程 Token
  │     currentNodeKey                      "光标停在哪"
  │     tokenState                          ACTIVE / WAITING / JOINING / COMPLETED / CANCELED
  │
  ├─ NodeState（每个已激活节点一份）         节点内部的任务状态
  │     statusBitmap                        3-bit 位图，按任务序号压缩
  │     version / lastAppliedLsn            乐观锁 + 防重放
  │
  └─ task_instance（MySQL 一行/处理人）      具体待办任务
```

**两句话记住分工**：
- `ExecutionToken` 回答"流程走到哪"（跨节点）；
- `NodeState` 回答"这个节点里的几个人审得怎么样了"（节点内）。

#### 按层归类：常见类速查

| 层 | 类 | 一句话职责 | 关键点 / 易混点 |
|---|---|---|---|
| 接入 | `ApprovalController`、`WorkflowInstanceController`、`TaskQueryController` | 参数绑定、统一响应、错误码 | 不写业务、不碰库 |
| 幂等 | `IdempotencyGuard` | 同 `commandId` 只执行一次 | 重复但 `payloadHash` 不同 = 冲突 |
| 路由补全 | `DefaultCommandResolver` | `taskId → instanceId/nodeId/tokenId`，不做分片 | 只补全，不执行 |
| 排队 | `SerialShardExecutor` | 4096 分片 FIFO，同分片 CAS 单写者 | 队列满快速失败 `WF-3501` |
| 提交器 | `KernelCommandSubmitter` | 加载上下文 → 校验 → 调内核 → 合并 ChangeSet → 落 WAL | **不做节点决策**；它是"记账员" |
| 调度内核 | `WorkflowKernel` / `DefaultWorkflowKernel` | 解释信号，推进/派生/合并 Token | **不碰数据库、不建任务** |
| Token 操作 | `ExecutionTokenManager` / `DefaultExecutionTokenManager` | `startRoot/fork/move/merge/spawnScope` | 内核把 Token 树手术委托给它 |
| 节点执行器 | `ApprovalNodeExecutor`、`GatewayNodeExecutor`、`StartNodeExecutor`、`EndNodeExecutor`、`SubProcessNodeExecutor`、`MultiInstanceNodeExecutor` | 每类节点"这次该产出什么变更" | 只产出 `ChangeSet + KernelSignal`，不碰 Token 树 |
| 节点路由 | `DefinitionScopedNodeExecutorRouter`（默认）+ `NodeExecutorResolver`（可选 SPI） | 按当前定义的 `NodeType` 分发；特殊节点可由 SPI 接管 | SPI 返回 `null` 时回退默认路由 |
| 路由策略 | `RouteStrategy` / `RouteStrategyResolver` | 决定出线（MOVE/FORK/JOIN/NONE） | 无状态纯函数；`routeStrategy` 名字要对上注册表 |
| 节点状态 | `NodeState`、`NodeStateRepository`、`NodeStateHydrator`、`NodeStateContainerManager` | 任务位图状态 + 按需水合 + 有界 Holder | Holder 淘汰只影响性能；水合 = DB 基线 + 未落库增量 |
| Token 持久化 | `ExecutionTokenRepository` | Token 树的读写 | 与 Cache 不同，它是事实来源之一 |
| Token 缓存 | `ExecutionTokenCache` / `L1ExecutionTokenCache` | 热点 Token 快照缓存 | 淘汰后从 DB/路由重建 |
| 待落库视图 | `PendingChangeStore` / `PendingChangeSetIndex` | ACK 后未刷盘的 ChangeSet，供"读己之写" | **不参与执行决策**，只影响查询可见性 |
| 待办内存源 | `PendingTaskFeed` | 新任务即时可查、完成即移除 | 进程重启后由 DB 兜底重建 |
| WAL | `WalGroupCommitDispatcher` / `WalGroupCommitChannel` / `WalRepository` | 分段并行的 group commit，**ACK 边界** | 同一实例固定同一段，避免全局单文件瓶颈 |
| 提交策略 | `DurableCommitter` → `AsyncPipelineCommitter` / `MySqlGroupCommitter` | 决定"什么时候算持久化成功" | 异步模式 ACK=WAL；强一致模式 ACK=MySQL 事务 |
| 异步落库 | `WriteBuffer` / `StorageSink` / `MyBatisStorageSink` | 按分片批量写 MySQL，失败二分隔离 | 已 ACK 的失败进重试/死信，不回滚 ACK |
| 变更信封 | `ChangeSet` | 一次命令的全部变更 | 原子性的唯一落点 |
| 权限 | `PermissionPolicy` / `AllowListPermissionPolicy` | 动作级授权 | 审批命令在 `submitDirect.validateCommand` 校验；发起权限在入队前 |
| 归属 | `ShardOwnership` / `ModuloShardOwnership` | 多节点时判断实例归谁 | 不归本节点 → 拒绝，避免双写 |
| 恢复 | `RecoveryOrchestrator` | 回放 WAL、重建 Join 半汇聚 | **只重建状态，不重新决策** |
| 子流程 | `SubProcessCoordinator` | 启动/回调/恢复子流程关系 | 关系行未落库时有界重试 |

#### 六组"长得像但完全不同"的名字

| A | B | 区别一句话 |
|---|---|---|
| `ExecutionTokenCache` | `PendingChangeStore` | Token 快照缓存 vs 未落库 ChangeSet 视图 |
| `ExecutionTokenRepository` | `ExecutionTokenCache` | 持久化事实 vs 进程内加速 |
| `NodeState` | `ExecutionToken` | 节点内任务状态 vs 跨节点光标 |
| `WorkflowKernel` | `KernelCommandSubmitter` | 只动 Token vs 加载/校验/记账 |
| `DurableCommitter` | `WriteBuffer` | "何时算持久化"的策略 vs "怎么异步落库"的实现 |
| `PermissionPolicy` | `ShardOwnership` | "你有没有权限做" vs "该不该由这个节点做" |

#### 读代码的推荐顺序（跟着一条 approve 走）

1. `ApprovalController.approve` —— 请求长什么样；
2. `IdempotencyGuard.guard` —— 重复请求在哪被挡；
3. `DefaultCommandResolver.resolve` —— `taskId` 怎么变成 `instanceId`；
4. `SerialShardExecutor.submit/drainOne` —— 在哪排队、谁执行；
5. `KernelCommandSubmitter.submitDirect` —— 加载了什么、校验了什么；
6. `DefaultWorkflowKernel.dispatch` —— Token 怎么动；
7. `ApprovalNodeExecutor.execute` —— 任务和节点状态怎么变；
8. `WriteBuffer.flushBatch` —— 最后怎么落库。

> 只跟一条链路走完，比横向读十个类更容易建立整体感。

---

## 2. 系统分层（图 1）

> [系统架构全景](diagrams/01-system-architecture.html)

```
调用方 ──HTTP──▶ 接入层（Controller 参数校验）
                    │
                    ▼
              幂等守卫（commandId + payloadHash）
                    │
                    ▼
              命令路由（taskId → 实例/节点）
                    │
                    ▼
          分片工作池（4096 分片，单写者串行）
                    │
                    ▼
          KernelCommandSubmitter（加载上下文 + 校验）
                    │
                    ▼
   WorkflowKernel（dispatch → applySignals：MOVE/FORK/JOIN/SCOPE）
                    │
                    ▼
   NodeExecutor（审批/网关/起止/子流程）+ RouteStrategy（流向策略）
                    │
                    ▼
        ChangeSet ──▶ WAL（ACK）──▶ WriteBuffer ──▶ MySQL
```

### 每层"做什么 / 不做什么"

| 层 | 做什么 | **不做什么**（重要） |
|---|---|---|
| Controller | 参数绑定、统一响应、错误码 | 不写业务逻辑、不碰数据库 |
| 幂等守卫 | 同 `commandId` 只执行一次 | 不判断业务是否合法 |
| 命令路由 | 补全 `instanceId`/`nodeId` | 不执行命令 |
| 分片工作池 | 同实例串行、跨实例并行 | 不关心节点类型 |
| 提交器 | 加载 ExecutionToken/NodeState、校验、调内核、落 WAL | 不做节点决策 |
| 内核 | 解释信号、推进/派生/合并 Token | 不碰数据库、不建任务 |
| 节点执行器 | 产出 ChangeSet + KernelSignal | **不碰 Token 树、不碰数据库** |
| WAL/WriteBuffer | 持久化与异步落库 | 不理解业务语义 |

> **新人最该记住的一句**：节点执行器只"出意图"，内核只"动光标"，提交器只"记账"。
> 三者职责不混，是这个项目能扩展新节点类型的前提。

---

## 3. 一次请求的完整旅程（图 2）

> [请求处理流水线](diagrams/02-request-pipeline.html)

以 `POST /tasks/{taskId}/approve` 为例，逐步拆解。每一步都标注"为什么"和源码位置。

### 步骤 1：HTTP 接入

`ApprovalController.approve`（`api/controller/ApprovalController.java:65`）

- 校验请求体（`commandId` 必填、`opinion` 可选、`variables` 可选）。
- 把 `taskId`、`commandId`、`action=APPROVE` 组装成 `Command`。
- `@OperatorId` 注入已校验的操作人；`@IdempotentCommand("approve")` 由切面统一调用 `IdempotencyGuard.guard`。

**失败会怎样**：参数校验失败返回 `WF-1001`；`commandId` 重复直接返回首次结果。

### 步骤 2：幂等守卫

`IdempotencyGuard.guard`（`infra/idempotent/IdempotencyGuard.java:41`）

- key = `commandId`，value = 执行结果 + `payloadHash`。
- 首次执行：真正调用 action，仅成功结果固化；异常或 `success=false` 响应会释放幂等锁。
- 重复执行且 `payloadHash` 相同：直接复用成功结果（不重复扣减、不重复建任务）。
- 重复执行但 `payloadHash` 不同：视为冲突，拒绝。

**为什么必须在最前面**：网络重试、前端重复点击、MQ 重投都很常见。
如果放在业务之后，就会重复执行审批。

### 步骤 3：路由补全

`DefaultCommandResolver.resolve`（`resolver/DefaultCommandResolver.java:33`）→ `hydrateRoute`

- 根据 `taskId` 反查 `task_instance`，补全 `instanceId`、`nodeId`。
- `add-sign` 只给 `instanceId` 时，按节点匹配兜底。
- 补全后按 `instanceId` 计算分片：`shardKey = hash(instanceId) % 4096`。

**为什么需要**：Controller 只知道 `taskId`，而分片、锁、执行都需要 `instanceId`。

### 步骤 4：进入分片队列（单写者）

`SerialShardExecutor.submit`（`runtime/worker/SerialShardExecutor.java:214`）→ `drainOne`（`:491`）

- 每个分片一条 FIFO 队列；同一分片同一时刻只有一个 `drainOne` 在执行（`scheduled CAS`）。
- **同一实例的所有命令串行**，不同实例并行（实现原理见 §11.1.1）。
- 队列满时快速失败，返回 `WF-3501`（可重试），避免雪崩。

**为什么这是性能与正确性的平衡点**：
- 如果不串行，同一实例的两个审批会并发改 `NodeState`，只能靠乐观锁重试，冲突率极高。
- 如果全局串行，吞吐又上不去。所以按实例哈希分片。

### 步骤 5：submitDirect 校验

`KernelCommandSubmitter.submitDirect`（`runtime/kernel/KernelCommandSubmitter.java:296`）

依次做：

1. `loadCommandContext`：加载 `ExecutionToken`（拿不到就从实例绑定重建根 Token）。
2. `loadAndValidateNodeState`：水合 `NodeState`（任务位图、版本）。
3. 校验任务归属（`taskId` 是否属于该实例/节点）、节点是否已终态、实例是否已终态。
4. 解析编译制品与 `NodeDefinitionProvider`（按命令携带的 `processDefId + version`，防止串版本）。
5. 组装 `NodeExecutionCommand`（Token 快照 + 节点状态 + 命令 + 变量帧 + 制品）。

**失败会怎样**：
- 实例不存在 → `WF-1404`
- 实例已终态 → `WF-3202`
- 节点已终态/任务不属于该节点 → `WF-3203`
- 都属客户端可理解的冲突，不是系统错误（日志级别也会区分）。

#### 5.1 `submitDirect` 的九段式执行顺序（顺序本身就是设计）

```
submitDirect
 ① validateCommand            权限 + 背压，未过直接抛错，零状态变更
 ② loadCommandContext         实例视图 + 目标 Token + "命令是否过期"校验
 ③ loadAndValidateNodeState   水合节点状态 + 任务归属校验
 ④ applyParentReturnTarget    子流程退回/跳审 → 标记父目标
 ⑤ prepareResumeContext       子流程恢复决策 + 变量帧
 ⑥ 组装 NodeExecutionCommand   Token + NodeState + 命令 + 变量 + 编译制品
 ⑦ kernel.schedule(mode)      单条命令推进 Token（SYNC 跑完整链 / ASYNC 只做决策）
 ⑧ postScheduleProcessing     补全 ChangeSet：父 Scope、子流程、终态、事件
 ⑨ commitChangeSet            WAL fsync，拿到 LSN —— 唯一 ACK 点
 ⑩ launchChildrenIfAny        WAL 确认后才启动子流程，避免孤儿实例
 ⑪ persistAndPublish          L1 / WriteBuffer / 内存发布 / ASYNC 续跑触发
```

（前五段是"准备与校验"，⑥⑦ 是"决策"，⑧ 是"补全变更"，⑨⑩⑪ 是"持久化与发布"。）

**为什么这个顺序不能换**：

| 顺序约束 | 如果违反 |
|---|---|
| 先校验再加载 | 未授权请求也会触发 DB/缓存查询，白耗资源 |
| 先校验 Token 位置再调度 | 旧分支的过期命令会以"旧 nodeId + 新节点"混合状态派发，导致网关重复 fork |
| `postScheduleProcessing` 必须在 commit 前 | 父 Token 推进、实例终态、子流程关系、完成事件不在同一个 ChangeSet 里 → 崩溃后状态割裂 |
| commit 必须在启动子流程前 | 父 Token 还没 `WAITING` 落盘就启动子实例 → 崩溃产生孤儿实例 |
| commit 必须在内存发布前 | 没确认的数据被发布到 L1/待办源 → 客户端看到"假成功" |
| 内存发布必须在 ASYNC 触发前 | 续跑命令读不到新任务/新 Token → 空跑或重复激活 |

**两个容易看漏的细节**：

- `changeSet.setInstanceId(instanceId)` 在 `schedule` 之后：内核只负责算变更，不知道实例 ID，由提交器统一盖章。
- `launchChildrenIfAny` 单独放在 WAL 之后：子流程启动是**外部副作用**，不能回滚，
  所以必须等"父 Token 已 `WAITING`"这条事实先持久化。

### 步骤 6：kernel.schedule

`DefaultWorkflowKernel.schedule` → `scheduleBranch`（`:455`）

- `scheduleBranch` 是"单条 Token 分支"的调度循环。
- 先 `dispatch` 当前节点，再沿 `MOVE` 自动流转，直到遇到"人点"（审批）、`FORK`（派生）、链深耗尽。

### 步骤 7：dispatch 单步执行

`DefaultWorkflowKernel.dispatch`（`:185`）七步：

1. `resolveExecutor`：按节点 key 路由到 `NodeExecutor`。
2. `nodeExecutor.execute`：节点干活，产出 `ChangeSet + KernelSignal`。
3. `considerDropTerminated`：分支进入终态时，从 fork 组剔除（仅 `drop_terminated` 模式）。
4. `appendGenericLifecycleEvents`：补生命周期事件。
5. `applySignals`：解释信号，推进/派生/合并 Token。
6. `recordNodeTransitions`：记录 from→to 流转轨迹。
7. END 收口：走到 END 置 `COMPLETED`；**ROOT 作用域同时把实例显式置 `COMPLETED`（terminate-end 语义）**，
   非 ROOT 作用域只生成 `ScopeCompletion` 通知父作用域。

### 步骤 8：审批节点决策

`ApprovalNodeExecutor.execute`（`runtime/node/ApprovalNodeExecutor.java:107`）

- **首次激活**（`taskCount == 0` 且有 `assignees`）：为每个处理人建任务。
- **常规动作**：`ApprovalPlanner.plan`（`:35`）在 `NodeState.copy()` 上评估签核策略。
- **转办/加签/退回/跳审/撤回**：走 `actionPlannedActions`（`:343`）。
- `DefaultPlannedActionApplier.execute` 把意图落成 `ChangeSet`。
- `signalsFrom`（`:428`）把跨节点激活意图转成信号：单目标 `MOVE`、多目标 `FORK`。

**为什么在副本上评估**：`plan` 会模拟 `setStatus`，如果在真实 `NodeState` 上做，失败重试会污染状态。

### 步骤 9：applySignals 推进 Token

`DefaultWorkflowKernel.applySignals`（`:681`）

| 信号 | 动作 |
|---|---|
| `MOVE` | `token.moveTo(target)` |
| `FORK` | `executionTokenManager.fork(...)`，第一个子 Token 当主线，其余进 `forkedTokens` |
| `SPAWN_SCOPE` | 开子作用域，父 Token 挂 `childTokenIds` |
| `JOIN` | `applyJoin` 记录到达，够数就 `merge` |
| `NONE` | 不推进（等人/挂起） |

### 步骤 10：合并 ChangeSet

`KernelCommandSubmitter` 把内核产出的业务变更，与实例启动/当前节点/流转记录/事件合并成**一个** `ChangeSet`。

**为什么必须一个**：这就是 1.3 说的原子性。审批通过 + 节点终态 + 建下一节点任务，必须同生共死。

### 步骤 11：WAL 确认 + 异步落库

`durableCommitter.submit(changeSet).join()`（`KernelCommandSubmitter.java:612`）

- 写 `pending_change`（WAL），拿到 LSN，才返回 ACK。
- 之后 `WriteBuffer.submit` 进异步队列，`flushBatch`（`writebuffer/WriteBuffer.java:571`）按分片批量写 MySQL。
- 同时更新 L1 缓存 / 内存 Holder，保证读己之写。

---

## 4. 发起流程（图 3）

> [发起流程时序](diagrams/03-start.html)

### 4.1 入口

`WorkflowInstanceController.start` → `WorkflowInstanceService.start`（`instance/WorkflowInstanceService.java:326`）

1. 校验 `AUTO_ACTIVATE` 权限。
2. 生成 `instanceId`（Snowflake）。
3. 根据配置决定走分片 Worker 还是直连（`shouldUseShardWorkerForStart`）。

### 4.2 startDirect 六个阶段

`startDirect`（`instance/WorkflowInstanceService.java:382`）

| 阶段 | 做什么 | 关键点 |
|---|---|---|
| ① 解析定义 | 从注册中心拿 `CompiledDefinition`，取 `startNodeKey` | 只查一次，后面复用 |
| ② 创建根 Token | `ExecutionToken.root(tokenId, startNodeKey, processDefId, version)` | `scopeType=ROOT`，绑定定义版本 |
| ③ Kernel 调度 | `kernel.schedule` 自动流转到首个审批节点 | start 不建任务 |
| ④ 组装启动 ChangeSet | 实例元数据 + 当前节点 + 流转记录 + `PROCESS_STARTED` 事件 | 与 ③ 的业务变更合并 |
| ⑤ WAL 确认 | 失败则拒绝 ACK | 唯一确认点 |
| ⑥ 兜底与可见性 | Token 快照同步写、ChangeSet 进 WriteBuffer、更新 L1 | 强一致查询能立即看到 |

### 4.3 新手常见疑问

**Q：为什么 start 节点不产生任务？**
A：START 只是"入口"，它的职责是把 Token 推向第一个真实节点。任务只在审批节点激活时创建。

**Q：为什么根 Token 要绑定 `processDefId + definitionVersion`？**
A：同一进程可能同时跑多个版本的定义。Token 必须记住自己属于哪版，否则运行时会用错 `RouteTable`。

**Q：发起后立刻查详情，为什么有时没数据？**
A：启动 ChangeSet 的落库是异步的。强一致查询会叠加内存 Holder / 待落库视图；直接查 MySQL 可能还没刷到。

---

## 5. 七类操作对照（图 4–7）

> [审批通过](diagrams/04-approve.html) · [转交/加签](diagrams/05-transfer-addsign.html) · [退回/跳审](diagrams/06-reject-jump.html) · [撤回](diagrams/07-withdraw.html)

### 5.1 一张表看懂所有操作

| 操作 | 入参重点 | 源任务 | 源节点 | 信号 | 节点是否终态 |
|---|---|---|---|---|---|
| `approve` | `opinion`、`variables` | `APPROVED` | 可能 `APPROVED`（策略满足） | `MOVE`/`FORK` | 策略满足时是 |
| `reject` | `opinion` | `REJECTED` | 可能 `REJECTED` | `MOVE`/`NONE` | 策略满足时是 |
| `transfer` | `targetAssigneeId` | `TRANSFERRED` | 不变 | `NONE` | 否 |
| `add-sign` | `taskId`、`targetAssigneeId`、`position` | 原任务不变 | 不变 | `NONE` | 否 |
| `reject-to-node` | `targetNodeDefKey` | `REJECTED` | `JUMPED` | `MOVE 目标` | 是 |
| `jump-to-node` | `targetNodeDefKey` | `VOIDED` | `JUMPED` | `MOVE 目标` | 是 |
| `withdraw` | 无 | 全部作废 | `VOIDED` | `NONE` | 是（实例 `CANCELED`） |

### 5.2 审批通过 / 驳回（图 4）

**链路**：Controller → 幂等 → 路由 → 分片 → `submitDirect` → `dispatch` → `ApprovalNodeExecutor` → `Planner` → `PlannedActionApplier` → `applySignals` → WAL。

**核心：签核策略在副本上评估**（详见 §6）。

**边界**：
- 节点未达终态（如会签只过了一人）→ 只改任务状态，信号 `NONE`，继续等人。
- 加签任务未完成 → 即使满足通过条件也不提前终态（`hasPendingAddSignTask` 门控）。
- 重复审批同一任务 → 幂等复用，或节点终态冲突 `WF-3203`。

### 5.3 转交 / 加签（图 5）

`ApprovalNodeExecutor.actionPlannedActions`（`:343`）

```java
ADD_SIGN → PlannedAction.addSignTask(sourceTaskId, newTaskId, targetAssignee, position)
TRANSFER → PlannedAction.transferTask(sourceTaskId, newTaskId, targetAssignee)
```

- 两者都会生成**新任务**，并建立任务关系（加签是父子关系，转交是替代关系）。
- 节点本身**不终态**，所以返回 `NONE`，不触发自动流转。
- `position` 只接受 `BEFORE` / `AFTER`，非法值直接拒绝（fail-closed）。

**为什么加签要门控终态**：会签场景下，若原审批人全部通过但加签人还没审，直接终态会绕过加签人。
所以策略评估时要检查"是否存在未完成加签"。

### 5.4 退回 / 跳审（图 6）

本质都是 **"结束源节点 + 激活目标节点"**：

```
markTaskDone(源任务, REJECTED/VOIDED)
terminateNode(JUMPED)
activateTargetNode(targetNodeDefKey)
  ↓ signalsFrom
MOVE target
  ↓ 内核自动 dispatch
目标节点执行器（审批建任务 / 网关决策）
```

**区别**：`reject-to-node` 的源任务记为 `REJECTED`（语义是"退回"），`jump-to-node` 记为 `VOIDED`（语义是"跳过"）。

### 5.5 撤回（图 7）

- 当前节点 `VOIDED`，实例 `RUNNING → CANCELED`。
- 返回 `NONE`，不再自动流转。
- 撤回后再次审批会命中实例终态校验。

---

## 6. 签核策略（进阶）

`ApprovalPlanner.plan`（`runtime/planner/ApprovalPlanner.java:35`）

| 策略 | 规则 | 典型场景 |
|---|---|---|
| `COUNTERSIGN` | 任一 `REJECT` → 节点 `REJECTED`；全部 `APPROVE` → `APPROVED` | 会签，所有人必须过 |
| `OR_SIGN` | 任一 `APPROVE` → `APPROVED`；全部完成仍无通过 → `REJECTED` | 或签，一人过即可 |
| `PERCENTAGE` | `通过数 / 任务数 >= threshold` → `APPROVED`；否则全完成 → `REJECTED` | 比例签 |

**实现要点**：
- 在 `state.copy()` 上模拟，不污染真实状态。
- 加签门控：存在未完成加签任务时，任何策略都不提前终态。
- 迟到/无效任务：`lateIneffectiveTaskIds` 标记为 `LATE_VOID`，不参与判定。
- 节点终态后，`signalsFrom` 决定去下一节点还是扇出。

---

## 7. 内核原理（进阶，图 2/8 配合看）

### 7.1 dispatch 与 scheduleBranch 的分工

```
scheduleBranch（一条分支的循环）
  ├─ dispatch（单步：当前节点执行 + 动 Token）
  ├─ 若产出 FORK → scheduleFork（递归每个子分支）
  ├─ 若产出 MOVE 且 chainDepth>0 → 构造下一命令，继续 dispatch
  └─ 否则停止（等人 / 链深耗尽 / 挂起）
```

**为什么要分两层**：
- `dispatch` 只回答"这个节点这次执行完，Token 停在哪"。
- `scheduleBranch` 负责"一条命令最多能自动走多远"（`chainDepth`、`loopGuard`、变量叠加）。
- 横切逻辑放循环层，节点执行器保持纯净。

### 7.2 五种 KernelSignal

| 信号 | 语义 | 谁发 |
|---|---|---|
| `MOVE` | 单 Token 走一步 | 起始、排他网关、审批终态、Join 汇聚完成 |
| `FORK` | 派生多个并行子 Token | 并行/包容网关、start union 扇出、审批 PASS 多线 |
| `JOIN` | 声明汇聚，等若干分支 | 汇聚网关 |
| `SPAWN_SCOPE` | 开子作用域 | 子流程内联片段、多实例 |
| `NONE` | 原地停留 | 审批等人、撤回、条件未命中 |

**`jointCounted` 的意义**：只有**网关类 fork** 才把"实际分支数"登记到 fork 组；
普通扇出（start/审批 PASS）不登记，下游 join 对它们**直接穿过不等待**。

### 7.3 run-to-completion 与深度控制

- 一条命令会沿 `MOVE` 自动跑完整段无需人工的链路（审批→网关→下一审批）。
- `chainDepth` 每跳递减，耗尽就停（防失控）。
- `loopGuard` 只对自环/循环节点累加，普通节点每次经过清零（防整个实例生命周期误累计）。

### 7.4 Fork/Join 动态 count（一个真实踩过的坑）

**错误做法**：编译器按"入边数"算 `requiredCount`。
**问题**：包容网关 fork 的分支是**条件的**——定义上有 3 条入边，运行时可能只命中 2 条。
如果 join 用静态 3，第 3 条永远不来 → **死锁**。

**现在的做法**：
1. 网关 fork 时，把**实际派生分支数**（条件只算命中的）登记到 `forkGroups`（key = fork 父 Token ID），
   并随同一个 `ChangeSet` 写入 `fork_group_state` 表（`expectedCount` / `droppedCount`）。
2. 分支到达 join 时，用 `父 Token ID` 反查 fork 组，得到 `expectedCount`。
3. `WAIT_ALL`：等满 `expectedCount`。
4. `DROP_TERMINATED`：某分支进入 `REJECTED/JUMPED/VOIDED` 终态就从需到达数剔除（`expectedCount - droppedCount`），join 提前放行。
5. 查不到 fork 组（普通扇出/直连）：`required=1`，直接穿过。
6. Join 收敛后立即删除 `fork_group_state` 行，表只保留在途汇聚，不随历史实例膨胀。

对应代码：`resolveRequiredJoinCount`（`DefaultWorkflowKernel.java:911`）、
`considerDropTerminated`（`:951`）、`applyJoin`（`:800`）、
`seedForkGroup`（`:889`）。

**为什么 count 要集中存**：分散到每个子 Token 会有一致性和冗余问题；集中一份，join 反查即可。
**为什么必须持久化**：`expectedCount` 是运行时才确定的事实，重启丢失后无法用编译期入边数安全兜底；
恢复编排通过 `fork_group_state` 重建，避免 Join 退化为 `required=1` 导致分支提前合并或下游重复执行。

### 7.5 子流程与多实例

- **内联片段**：`SubProcessNodeExecutor` 发 `SPAWN_SCOPE`，父 Token 挂起，子 Token 在子作用域跑。
- **独立实例**：`SubProcessCoordinator` 登记关系 → 启动子实例 → 子完成发 `SUB_PROCESS_COMPLETED` 事件 → 监听器投递 `SUB_PROCESS_RESUME` 给父实例 → 父 Token 继续。
- **恢复竞态**：子流程完成太快时，父侧的"关系行"可能还没刷盘；恢复命令查不到关系会安排**有界延迟重试**，避免父流程永久挂起。

---

## 8. 路由策略（图 1 中 RouteStrategy）

> 源码 `runtime/route/`

### 8.1 为什么把"找流向"抽成策略

老写法：`GatewayNodeExecutor` 里 `if (parallel) ... else if (exclusive) ...`，
再加上 `RouteTableReader` 的 8 个分支方法，新增节点类型要改内核。

新写法：

```java
RouteStrategy.resolve(RouteContext) → RouteDecision(kind, targets, chainDepth, joinCounted)
```

- 每个节点类型一个策略类；新增类型 = 新增策略 + 注册，不改内核。
- 自定义路由 = 实现 `RouteStrategy` 并注册，定义里写 `"routeStrategy": "myRule"`。
- 前端设计器可以生成"策略名 + 出线参数"（**注意：策略逻辑是后端代码，不是前端生成代码**）。

### 8.2 内置策略

| 策略 | 规则 |
|---|---|
| `StartRouteStrategy` | union：命中条件线 + 全部无条件线，去重；1 条 `MOVE`，多条 `FORK`（普通扇出，不登记 join） |
| `ParallelRouteStrategy` | 全部出线 `FORK`，`joinCounted=true` |
| `ExclusiveRouteStrategy` | 首个条件命中，否则无条件默认线，否则 `NONE` |
| `InclusiveRouteStrategy` | 全部条件命中 `FORK`；单个命中 `MOVE`；无命中回退全部出线 |
| `JoinRouteStrategy` | 声明 `JOIN`，真实收敛由内核按 fork 组动态判定 |

### 8.3 策略的约束

- **无状态、纯函数**：只读 `RouteContext`，不持有跨调用状态（保证跨定义共享安全）。
- **不可变上下文**：`variables` / `routeTable` 都是只读快照。
- **fail-open vs fail-closed**：找不到策略时 `NONE`（不崩），但定义校验在部署期已经拦掉非法图。

### 8.4 自定义 NodeExecutor（SPI）

默认情况下，`DefinitionScopedNodeExecutorRouter` 按 `NodeType` 选择共享执行器。
如果某个特殊节点需要完全自定义执行逻辑（例如对接外部审核系统），不需要改 Router：

1. 实现 `NodeExecutor`；
2. 实现 `NodeExecutorResolver`，按 `NodeExecutionCommand` 判断是否接管；返回 `null` 表示不接管；
3. 把 resolver 注册为 Spring Bean。Kernel 会优先询问它，未命中再回退 `DefinitionScopedNodeExecutorRouter`。

```java
@Bean
NodeExecutorResolver specialNodeResolver() {
    NodeExecutor special = new SpecialNodeExecutor();
    return command -> "specialApprove".equals(command.token().currentNodeKey())
            ? special
            : null;
}
```

注意：

- 入参是完整 `NodeExecutionCommand`，自定义实现可以读 `compiledDefinition()` / `nodeDefinitionProvider()`，
  避免多个定义或版本复用同名 `nodeKey` 时串语义。
- 自定义执行器仍然只产出 `ChangeSet + KernelSignal`，不直接改 Token 树；
  出线仍由 `RouteStrategy` 决定，SPI 只负责"这个节点由谁执行"。
- 返回 `null` 表示"我不接管"，让默认路由继续处理；不要用异常表达未命中。

---

## 9. 编译流水线（图 9）

> [发布定义时序](diagrams/09-deploy.html)

`JsonDefinitionCompiler.compileArtifacts`（`definition/compiler/JsonDefinitionCompiler.java:68`）

### 9.1 三个阶段

| 阶段 | 做什么 | 产出 |
|---|---|---|
| `Normalize` | AST 规范化、默认值（链深 8、loopGuard 0 等） | `NormalizedDefinition` |
| `SemanticCheck` | 节点类型、连线目标、可达性、环、PASS 出线、网关无条件线约束 | `SemanticDefinition` |
| `GraphOptimize` | 生成 `ExecutionGraph`、`RouteTable`、`JoinDependency`、隐式 END | `CompiledDefinition` |

### 9.2 部署期必须拒绝的情况（fail-fast）

- 未知节点类型 / 未知连线目标。
- `PASS`（正常完成）没有出线，且未开 `allowImplicitPassEnd=true`。
- 自环没有 `loopGuard`。
- 非排他网关存在多条无条件线（语义歧义）。
- 必填字段缺失（`strategy`、`timeout.action`、`subProcessKeys` 等）。

**为什么部署期拒绝**：运行时猜测会变成"线上某个实例卡死"，比部署失败难排查 100 倍。

---

## 10. 持久化与恢复（进阶）

### 10.1 写路径

```
ChangeSet
  ├─ WAL（pending_change，fsync）      ← ACK
  ├─ Token 快照同步写（强一致查询底）
  ├─ WriteBuffer 队列（按分片批量）
  └─ L1 缓存 / 内存 Holder 更新
```

`WriteBuffer.flushBatch`（`writebuffer/WriteBuffer.java:571`）：
- 按分片批量写，减少事务次数。
- 批量失败会二分隔离，定位坏的那条，避免整批重试。
- 乐观锁冲突属于**预期业务竞争**，收敛而非死信。

### 10.2 恢复

`RecoveryOrchestrator.recover`（`recovery/RecoveryOrchestrator.java:126`）

1. `replayUnflushedChanges`：按分片找出 WAL 中未刷盘的 LSN，逐条回放 ChangeSet，
   并重放其中的 Token 快照（恢复 Token 树）；同时收集 WAL 中的 fork 组变更作为覆盖层。
2. `purgeTerminalForkGroups`：只清理**已终态/实例行不存在**且超过
   `workflow.fork-group-retention-days` 的 `fork_group_state` 残留；RUNNING 实例无论等多久都保留。
3. `rebuildJoinArrivals`（`:199`）：从 `join_arrival` 表重建半汇聚集合 → `kernel.seedJoinArrival`。
4. `rebuildForkGroups`（`:241`）：合并 `fork_group_state` 与 WAL 覆盖层后重建网关 fork 组配额
   → `kernel.seedForkGroup`，保证重启后 Join 仍按实际派生分支数（而非静态入边数）汇聚。

**关键设计**：恢复**只重建状态，不重新决策**。已确认的到达事件只补集合，不触发 merge；
避免"恢复过程又汇聚一次"。回放时若异步队列满，会先同步刷出旧数据再重试，禁止静默丢弃 WAL。
fork 组的内存重建不能只读 DB：WAL 重放是异步的，崩溃窗口内最后一次配额只存在于 WAL，
因此用"DB 行 + WAL 覆盖层（upsert/removal 后写覆盖先写）"合并，避免 Join 退化为 `required=1`。
`fork_group_state` 采用"收敛即删"策略，正常路径不会积累历史数据；启动清理只兜底异常终止残留。

---

## 11. 并发模型与失败语义（进阶）

### 11.1 三层并发控制

| 层次 | 机制 | 解决的问题 |
|---|---|---|
| 命令级 | 幂等守卫（commandId + payloadHash） | 重复请求 |
| 实例级 | 分片单写者（4096 FIFO） | 同实例并发写 |
| 数据级 | 乐观锁（version） | 跨节点/异步落库竞争 |

### 11.1.1 什么叫"单写者串行"（最容易被误解的一条）

**先纠偏**："写者"不是数据库连接，"单写者"也不是"全局只有一个线程在干活"。

它的准确含义是：

> **对"同一个流程实例"来说，同一时刻只有一条线程在执行它的命令，并且按到达顺序（FIFO）一条接一条执行。**

#### 用一个类比

把每个流程实例想成一个**银行账户**：

- 同一个账户的记账，只能由一个柜员依次做（避免两个人同时改余额，互相覆盖）。
- 不同账户可以同时由不同柜员办理（不然整个银行就一个窗口，吞吐为 1）。
- 柜员是共享的：银行有 32 个柜员（Worker 线程），但要服务 4096 个账户窗口（分片队列）。

#### 具体怎么实现（`SerialShardExecutor`）

```
instanceId
   │ hash(fmix64) % 4096
   ▼
shardKey ──▶ SerialShard（FIFO 队列 + 一个 CAS 标志）
                 │
                 │ 命令 A1、A2、A3 依次入队
                 ▼
        scheduled.compareAndSet(false, true)
                 │ 只有 CAS 成功的线程能启动 drainOne
                 ▼
        共享 Worker 线程池（默认 32 个）
                 │ drainOne 里同步执行：
                 │ 校验 → kernel.schedule → WAL fsync → 发布
                 ▼
        队列空 → scheduled=false；非空 → 再调度一次
```

- **同一个 shard**：CAS 保证同一时刻只有一个 `drainOne` 在执行 → 命令严格串行。
- **不同 shard**：可以由不同 Worker 同时执行 → 不同实例真正并行。
- **没有"每实例一个线程"**：4096 个队列共享 32 个线程，空闲队列不占线程。
- **没有"全局锁"**：如果全局串行，吞吐就退化成 `1 / 单命令耗时`。

#### 为什么必须这样

同一实例的两条命令（比如两个人同时点"通过"）如果并发执行，会同时读到 `NodeState` 的同一个版本：

```
线程1 读 version=3 → 把节点改为 APPROVED → 写 version=4
线程2 读 version=3 → 也认为节点还是 PENDING → 也写 version=4
```

结果要么乐观锁冲突（一个失败重试），要么状态被覆盖。
更糟的是顺序可能反转：`reject` 先执行、`approve` 后执行，最终状态与用户操作顺序相反。

单写者串行把这类问题从"运行时靠重试收敛"提前到"结构上不可能发生"。

#### 它**不**意味着什么（常见误解）

| 误解 | 事实 |
|---|---|
| "全局只有一个线程" | 32 个 Worker 并行处理不同分片 |
| "一个实例占一个线程" | 实例只占队列，不占线程；空队列不消耗线程 |
| "所有命令都要排队" | 只有**同实例**命令排队；不同实例互不影响 |
| "队列无限长" | 队列有容量上限，满了快速失败返回 `WF-3501`（可重试），防止雪崩 |
| "多节点也只有一个写者" | 多节点靠分片归属（`ShardOwnership`）保证同一实例只路由到一个节点 |

#### 你能观察到的现象

- 同一实例连续发两条命令，第二条会在第一条 WAL fsync 完成后才开始执行。
- 不同实例的命令可以同时在不同 Worker 上跑（CPU 核数足够时）。
- 压测时同一实例打太高并发，会看到 `WF-3501`（背压），而不是数据错乱。

### 11.2 乐观锁冲突不是错误

`WriteBuffer` / `MyBatisStorageSink` 遇到 `OptimisticConflictException` 时会"收敛"：
- 说明另一个并发写已经改了这行，当前变更不再需要。
- 不进死信、不报警 error（压测时大量出现是正常现象）。

### 11.3 失败分类

| 失败 | 表现 | 处理 |
|---|---|---|
| WAL fsync 失败 | 命令返回失败 | 不 ACK，客户端可重试 |
| WriteBuffer 落库失败 | 已 ACK | 二分隔离 → 死信 → 恢复重放 |
| 命令执行异常 | 幂等记录失败结果 | 区分可重试（`WF-3501`）与不可重试 |
| 节点终态冲突 | `WF-3203` | 客户端重复/竞态，正常收敛 |
| 实例终态 | `WF-3202` | 拒绝 |
| 定义非法 | `WF-3001` | 部署期拒绝 |
| 定义不存在 | `WF-1404` | 拒绝 |

---

## 12. 状态机（图 8）

> [状态机](diagrams/08-state-machine.html)

### 12.1 三层状态 + Token

| 层 | 状态 | 存储 |
|---|---|---|
| 实例 | `RUNNING(0)` / `COMPLETED(1)` / `TERMINATED(2)` / `CANCELED(3)` / `REJECTED(4)` | `process_instance.status` |
| 节点 | `PENDING(0)` / `APPROVED(1)` / `REJECTED(2)` / `JUMPED(3)` / `VOIDED(4)` | `node_aggregate.status` |
| 任务 | `PENDING(0)` / `APPROVED(1)` / `REJECTED(2)` / `TRANSFERRED(3)` / `VOIDED(4)` / `TIMEOUT_HANDLED(5)` | `task_instance.status` |
| Token | `ACTIVE` / `WAITING` / `JOINING` / `COMPLETED` / `CANCELED` | `execution_token` |

> 任务状态用 3-bit 位图压缩在 `NodeState.statusBitmap` 里（按任务序号编码，WAL 重放天然幂等），减少一次查表。

### 12.1.1 `tokenState` 是 Token 级，不是节点级也不是任务级

三层对象各有自己的状态，粒度和持有者都不同：

| 层 | 对象 | 状态字段 | 粒度 / 主键 |
|---|---|---|---|
| 分支 | `ExecutionToken` | `tokenState` | 一枚 Token = 一条执行分支 |
| 节点 | `NodeState` | 节点状态 + `statusBitmap`（每个任务 3 bit） | `nodeId = f(tokenId, nodeKey)` |
| 任务 | `task_instance` | `PENDING/APPROVED/REJECTED/...` | 每个处理人一行 |

关键点：**节点聚合 ID 由 `(tokenId, nodeKey)` 共同决定**（`NodeIdCodec.nodeIdFor`），
所以"同一个节点 key 在不同分支上"是两个不同的 `NodeState`。

#### 一个节点配 3 个审批人时

```
1 枚 Token（tokenId=100）
  └─ currentNodeKey = "manager_approve"
       tokenState = ACTIVE        ← 只有 1 个值，不随审批人数量变化
  └─ NodeState(nodeId = f(100,"manager_approve"))
       statusBitmap = [PENDING, PENDING, PENDING]   ← 3 个任务各占 3 bit
       └─ task_instance × 3（张三 / 李四 / 王五）
```

- 3 个审批人产生 **3 条任务**，但仍是 **1 枚 Token、1 份 NodeState**；
- 张三通过后：他的任务 `APPROVED`，`statusBitmap` 变一位，**`tokenState` 仍是 `ACTIVE`**；
- 会签全部通过后：`NodeState` 置 `APPROVED`，节点执行器发出 `MOVE` 信号，Token 才移动。

#### 什么事件会改 `tokenState`

| 事件 | 变化 | 代码 |
|---|---|---|
| 创建 Token | → `ACTIVE` | `ExecutionToken.root/child` |
| 走到 Join 但未凑齐 | → `WAITING` | `DefaultWorkflowKernel:843` |
| Join 凑齐，原分支收口 | → `COMPLETED` | `DefaultWorkflowKernel:836` |
| 子流程父 Token 挂起 | → `WAITING` | `SubProcessCoordinator:227` |
| 走到 END | → `COMPLETED`，ROOT 作用域同时终止实例 | `DefaultWorkflowKernel:230` |
| 审批人通过/驳回 | **不变**（只改 `NodeState`/任务） | `ApprovalNodeExecutor` |

#### 什么时候"一个节点"会有多枚 Token

只有**流程结构**造成的分支才会：

| 场景 | Token 数 | 说明 |
|---|---|---|
| 普通审批节点配多个审批人 | 1 | 多任务共享同一 Token |
| 并行/包容网关 | 每条命中分支 1 枚 | `FORK` 派生 |
| 多实例节点 | 每个实例目标 1 枚 | `MULTI_INSTANCE` 作用域子 Token |
| 子流程 | 父 1 枚 + 子作用域 Token | 父 `WAITING` |

> 一句话：**审批人数量影响"任务数"，不影响"Token 数"；
> `tokenState` 描述的是分支还能不能被调度，不描述节点里审到第几个人了。**

### 12.2 Token 状态 ≠ 实例状态（最常被问的问题）

**一个实例有多枚 Token**（根 Token、fork 子 Token、子流程 Token、多实例 Token），
但**每枚 Token 的 `tokenState` 是各自独立的**，同一时刻可以完全不同。
实例状态不是"下发"给 Token 的，而是从所有 Token **汇总推导**出来的。

以并行网关 fork 出 A、B 两条分支为例：

| 时刻 | Token A | Token B | fork 父 Token | 实例 |
|---|---|---|---|---|
| fork 后 | `ACTIVE`（A 待审） | `ACTIVE`（B 待审） | `ACTIVE`（等子） | `RUNNING` |
| A 先到 Join | `WAITING`（等 B） | `ACTIVE` | `ACTIVE` | `RUNNING` |
| B 也到 Join，凑齐合并 | `COMPLETED` | `COMPLETED` | `ACTIVE`（合并产物继续走） | `RUNNING` |
| 合并产物走到 END | — | — | `COMPLETED` | `COMPLETED` |

> 这里的“走到 END”是 ROOT 作用域终止事件：即使还有兄弟分支未完成，实例也会立即
> `COMPLETED`，兄弟 Token 统一 `CANCELED`，未完成任务作废——否则未到 Join 的 END 分支
> 会让汇聚永久等不齐。

**特别注意 `ACTIVE` 的语义**：它表示"**可被调度**"，不是"正在执行"。一枚 Token 停在审批节点等人工处理，仍然是 `ACTIVE`——因为后续命令随时可以到达。
真正"等人"的是节点的 `PENDING` 状态，不是 Token。

`WAITING` 也不是"等人审批"，而是"等**外部事件**"：Join 没凑齐、子流程没完成。

> 实现上，实例进入终态时提交器会扫描同一实例仍未完成的 Token 并统一置为 `CANCELED`，
> 与实例状态同一 ChangeSet 落库；之后所有命令都会被终态校验挡住。
> 这样 `execution_token` 不会残留“终态实例 + 活跃分支”的矛盾状态。

### 12.3 实例完成判定

现在有两条收口路径：

```text
① ROOT 作用域 Token 到达 END
   → 实例立即 COMPLETED（终止语义）
   → 同一实例其他 ACTIVE / WAITING / JOINING Token 全部 CANCELED
   → 未完成任务由落库层作废
   → 不再等待 Join：到 END 的分支永远不会再流入汇聚点
```

```text
② 没有显式 END 终止时，按全量 Token 汇总判定
所有 Token 都是 COMPLETED / CANCELED
  且 没有 ACTIVE / WAITING / JOINING 的 Token
  且 没有显式状态变更
→ 实例 COMPLETED
```

为什么规则 ① 必须存在：并行分支中一条线直接连 END 时，它不会再到达 Join；
若仍按“等所有分支完成”处理，`WAIT_ALL` 汇聚会永久等不齐。规则 ① 把 END 明确定义为
**实例终止事件**，结果不再依赖“END 是否和 fork 在同一个命令里”的时序。
非 ROOT 作用域（内联子流程/多实例）的 END 不终止实例，只生成 `ScopeCompletion`。

对应代码：`KernelCommandSubmitter.propagateParentCompletion`（`:1327` 汇总判定）
与 `:578` 的收口逻辑。

**为什么**：并行分支、子流程、多实例都可能还有活着的 Token。
只看根 Token 会提前完成。

**为什么不能让所有 Token 共用实例状态**：如果实例一 `RUNNING` 就把所有 Token 刷成同一个值，
Join 就无法判断"哪条分支真的完成了"，恢复也无法重建每个分支的进度；
实例状态是**汇总结果**，不是事实源。

### 12.4 等待是显式状态

- Join 未达阈值：分支 Token `WAITING`。
- 子流程父 Token：`WAITING`（等子完成回调）。
- 等待中的 Token 不参与自动流转，但会阻止实例提前完成。

---

## 13. 性能与架构：为什么这样设计（含代价与边界）

> 这一节不吹"高性能"。只回答三个问题：**快在哪、为什么清晰、什么时候不适用**。
> 所有数字都能在仓库里找到出处，且标明口径。

### 13.1 一句话结论

> 这套设计的性能不是来自"某个更快的框架"，而是来自**把一次写请求的成本结构重新排列**：
> 用 WAL 把"必须同步等待"的部分压到一次顺序追加 + fsync，
> 把"可以晚点做"的部分（业务表落库、事件投递）挪到异步批处理，
> 再用单写者分片消除同实例并发冲突。代价是引入了异步窗口和单实例串行上限。

### 13.2 性能从哪来：七个机制，逐条讲清收益与代价

| # | 机制 | 为什么快 | 代价 / 约束 |
|---|---|---|---|
| 1 | **WAL Group Commit** | 多个命令的 WAL 记录合并成一次 `fsync`，把磁盘同步成本摊销到一批；顺序追加远快于随机写 | 需要后台 commit 线程与攒批窗口；极端低延迟单条命令会多等一个攒批周期 |
| 2 | **WriteBuffer 异步批量落库** | ACK 只等 WAL，不等 MySQL 事务；业务表按分片批量写，减少事务次数 | 产生"已 ACK 但 MySQL 未可见"的窗口，强一致读必须叠加内存/待落库视图 |
| 3 | **分片单写者（4096）** | 同一实例串行 → 几乎消除同实例乐观锁冲突与重试；不同实例跨分片并行（详见 §11.1.1） | 单实例吞吐有上限：同一实例的命令不能真正并行 |
| 4 | **节点执行器零 DB 访问** | 编译制品（`RouteTable`/`JoinDependency`/节点定义）全在内存，节点决策不查库 | 定义必须在部署期编译好；运行期改定义不生效（需重新部署版本） |
| 5 | **Run-to-completion 自动流转** | 一次审批命令在同一次调度里跑完整段自动链（审批→网关→下一审批建任务），减少 WAL/线程/DB 往返 | 链路越长单命令越慢；用 `chainDepth`/`loopGuard` 截断，超长链分批 |
| 6 | **内存优先读取** | L1 ExecutionToken 缓存、`NodeStateContainerManager` Holder、内存待办源、路由索引，读路径大多不落库 | 内存状态需要在恢复时重建；多节点部署需要分片归属保证同一实例只落一个节点 |
| 7 | **不可变快照 + 位图状态** | `ExecutionToken` 不可变，读不用加锁；任务状态用 3-bit 位图压缩，重放天然幂等 | 每次推进产生新对象，GC 压力随 Token 数增长；位图容量受任务数上限约束 |

**为什么不是"全同步"或"全异步"**：
- 全同步（命令直接写 MySQL 再返回）：延迟被事务和锁等待支配，并发一上来就排队。
- 全异步（进队列就返回）：无法承诺"收到 200 就不丢"。
- 本项目的折中：**WAL 同步 + 业务表异步**，用一次顺序写换掉一次随机事务。

### 13.3 架构为什么清晰：五个设计决策

| 决策 | 带来的清晰度 |
|---|---|
| **单一变更点**：所有变更装进 `ChangeSet` | 原子性有唯一落点；审计、事件、快照都能同批落库；测试只需断言一个信封 |
| **运行时纯净**：`NodeExecutor` 只产出 `ChangeSet + KernelSignal` | 新增节点类型不用懂 Token 树/数据库；内核不用懂业务 |
| **编译制品不可变** | 运行时无锁共享；不会出现"改一个定义影响所有实例"；恢复时按版本可重现 |
| **策略模式**：`RouteStrategy` 负责"找流向" | 节点类型与路由算法解耦；自定义路由可插拔；每个策略可单独单测 |
| **显式状态机** | 实例/节点/任务/Token 状态可枚举、可对账；`WAITING` 是显式状态，不会"假装完成" |

### 13.4 实测数据（仓库内结果，口径优先）

来源：`perf/results/full-api-stress-20260919-230504.json`

**口径（很重要，避免误读）**
- 单节点：`nodeCount=1`，`shardCount=4096`；
- 环境：本机 + 本地 MySQL + 文件 WAL（非生产集群、非独立压测机）；
- 每接口写 60 次、读 600 次；吞吐是**该窗口内的有效值**，受并发设置与客户端限制，**不代表峰值**；
- P50/P99 单位毫秒，包含完整链路（HTTP → 幂等 → 分片 → 内核 → WAL ACK）。

**写接口**

| 接口 | 成功 | P50 (ms) | P99 (ms) | 吞吐 (req/s) |
|---|---|---|---|---|
| `POST /instances/start` | 60/60 | 16.8 | 26.0 | 513.5 |
| `POST /tasks/{id}/approve` | 60/60 | 72.8 | 103.9 | 67.0 |
| `POST /tasks/{id}/reject` | 60/60 | 44.2 | 58.3 | 89.3 |
| `POST /tasks/{id}/transfer` | 60/60 | 44.2 | 67.2 | 85.9 |
| `POST /instances/{id}/add-sign` | 60/60 | 45.3 | 62.2 | 88.7 |
| `POST /tasks/{id}/jump-to-node` | 60/60 | 43.8 | 55.6 | 92.6 |
| `POST /tasks/{id}/reject-to-node` | 60/60 | 38.9 | 57.2 | 93.5 |
| `POST /instances/{id}/withdraw` | 60/60 | 41.8 | 63.3 | 87.7 |

**读接口（节选）**

| 接口 | 成功 | P50 (ms) | P99 (ms) | 吞吐 (req/s) |
|---|---|---|---|---|
| `GET /instances/{id}/status` | 600/600 | 4.3 | 15.8 | 3530.3 |
| `GET /definitions` | 600/600 | 4.8 | 22.7 | 3420.6 |
| `GET /cluster/identity` | 600/600 | 4.4 | 11.1 | 3834.9 |
| `GET /instances/{id}` | 600/600 | 15.5 | 28.0 | 1236.6 |
| `GET /tasks/pending-feed` | 600/600 | 16.7 | 25.6 | 1138.4 |
| `GET /instances/{id}/current-nodes` | 600/600 | 17.5 | 34.8 | 1098.9 |
| `GET /tasks?assigneeId&status` | 600/600 | 16.0 | 60.8 | 1072.9 |
| `GET /definitions/{id}/instances` | 600/600 | 46.4 | 84.2 | 408.1 |

**怎么读这组数**
- **读明显快于写**：读走内存/缓存或单表查询；写要经过分片串行 + 内核调度 + WAL fsync。
- **写里 `approve` 最慢（P50 72.8ms）**：它通常触发更长的自动流转（下一节点建任务）与更多变更，
  单次成本高于只改自身状态的 `transfer`/`withdraw`。具体差异要结合单命令链路追踪看，不要只用均值归因。
- **吞吐低不等于架构差**：60 次的窗口主要验证正确性与稳定性；峰值吞吐需要固定并发、独立压测机、
  更长窗口，见 `docs/performance-test.md` 的口径说明。

### 13.5 代价、边界与"什么时候不该用"

| 代价 / 边界 | 具体表现 | 建议 |
|---|---|---|
| **单实例串行** | 同一实例每秒数百命令会排队 | 单实例高频场景（如秒杀式批量审批）需要拆分实例或改并发模型 |
| **异步落库窗口** | 写后立即用纯 MySQL 查询可能看不到 | 用强一致查询接口；对账任务接受最终一致 |
| **WAL 写放大** | 每命令至少一次顺序写 + fsync | 磁盘 IOPS 是硬约束；高吞吐要关注 fsync 延迟 |
| **内存状态** | Holder/join 集合/L1 缓存占内存，恢复要重建 | 控制实例规模；关注恢复时间与内存水位 |
| **单机 JVM** | 多节点需要分片归属，否则同一实例可能被两节点同时处理 | 多节点部署必须配置归属与故障转移 |
| **超长自动链** | 单命令链路长会抬高 P99 | 用 `chainDepth`/`loopGuard` 截断，必要时拆节点 |
| **超大定义** | 编译慢、制品占内存、语义校验复杂 | 控制单定义节点数；拆分流程或子流程 |

### 13.6 怎么在你自己的环境验证

不要直接引用上面的数字。按 `docs/performance-test.md` 的口径重新测：

1. 固定并发、固定时长、独立客户端机器；
2. 记录 P50/P95/P99 + 成功/拒绝/超时；
3. 同时采集 MySQL QPS/事务数/锁等待、WAL fsync 延迟、GC、队列积压；
4. 压测脚本见 `perf/`（`run_baseline.py`、`run_reads.py`、`run_flow_scenarios.py`）；
5. 结论必须写清"环境 + 并发 + 数据量 + ACK 边界"，否则不可比较。

> 一句话：**这套架构的强项是"可恢复的写入吞吐 + 清晰的扩展边界"，
> 不是"单实例极限并发"。选型时按这个边界判断，才不会误用。**

## 14. 关键不变量（背下来）

1. **WAL 先确认再 ACK**：收到 200 = 已持久化。
2. **同一实例单写者串行**：分片内 FIFO，跨分片并行。
3. **编译制品不可变**：运行期只读，跨实例/版本共享安全。
4. **节点执行器纯净**：只产出 `ChangeSet + Signal`，不碰 Token 树/数据库。
5. **信号语义单一**：`MOVE` 是唯一能触发自动流转的信号；`NONE` 一定停。
6. **策略无状态**：`RouteStrategy` 只读上下文，不持有可变状态。
7. **部署期 fail-fast**：非法定义不上线，运行时不猜。

---

## 15. 常见坑（新手最容易踩）

| 坑 | 现象 | 原因 / 解法 |
|---|---|---|
| 审批后实例没到下一个节点 | Token 停住 | 检查信号是否 `NONE`（节点未终态 / 加签未完成） |
| 包容网关 join 永远等不完 | 实例永久 RUNNING | 不要用编译期静态入边数；确认 fork 组登记了实际分支数 |
| 子流程父流程卡死 | 父 Token 一直 WAITING | 子完成回调的关系行可能未落库；启用恢复重试 |
| 发起后立刻查 MySQL 没有 | 查询为空 | 落库是异步的；用强一致查询接口 |
| 重复审批扣了两次 | 任务被重复处理 | `commandId` 必须每次唯一且固定；不要用随机值重试 |
| 加了新节点类型但运行时走了审批 | 行为不对 | 检查 `DefinitionScopedNodeExecutorRouter` 的 `NodeType → NodeExecutor` 映射 |
| 自定义路由不生效 | 走了默认策略 | 定义里 `routeStrategy` 名字要与注册表 key 一致 |
| 大量乐观锁冲突日志 | 看起来像报错 | 属于正常业务竞争，被收敛，不进死信 |

---

## 16. 自测题

### 新手 5 题

1. 一个 `approve` 请求从进来到返回 200，经过哪 11 步？（§3）
2. `instanceId`、`tokenId`、`nodeId` 分别是什么？谁生成？（§1.2）
3. 为什么 start 节点不建任务？（§4.3）
4. 转交和加签之后，节点为什么还是 PENDING？（§5.3）
5. 实例什么时候才算 COMPLETED？（§12.2）

### 进阶 5 题

1. 为什么 join 不能用编译期算好的入边数？现在怎么解决？（§7.4）
2. `dispatch` 和 `scheduleBranch` 为什么分两层？各自负责什么横切逻辑？（§7.1）
3. WAL 已经确认但 MySQL 没落库，进程崩溃后数据会丢吗？怎么恢复？（§10）
4. 同一个实例的两个 approve 并发进来，系统如何保证顺序？在哪里排队？（§11.1）
5. 为什么签核策略要在 `NodeState.copy()` 上评估？直接在真实状态上会怎样？（§6）

---

## 17. 源码索引（按链路）

| 概念 | 类 / 方法 | 位置 |
|---|---|---|
| 审批入口 | `ApprovalController.approve` | `api/controller/ApprovalController.java:65` |
| 幂等 | `IdempotencyGuard.guard` | `infra/idempotent/IdempotencyGuard.java:41` |
| 路由补全 | `DefaultCommandResolver.resolve` | `resolver/DefaultCommandResolver.java:33` |
| 分片排队 | `SerialShardExecutor.submit` / `drainOne` | `runtime/worker/SerialShardExecutor.java:214 / :491` |
| 命令提交 | `KernelCommandSubmitter.submitDirect` | `runtime/kernel/KernelCommandSubmitter.java:296` |
| WAL ACK | `durableCommitter.submit(...).join()` | `KernelCommandSubmitter.java:612` |
| 内核单步 | `DefaultWorkflowKernel.dispatch` | `runtime/kernel/DefaultWorkflowKernel.java:179` |
| 自动流转 | `DefaultWorkflowKernel.scheduleBranch` | `DefaultWorkflowKernel.java:448` |
| 信号解释 | `DefaultWorkflowKernel.applySignals` | `DefaultWorkflowKernel.java:681` |
| Join 汇聚 | `DefaultWorkflowKernel.applyJoin` | `DefaultWorkflowKernel.java:789` |
| Join 动态 count | `resolveRequiredJoinCount` | `DefaultWorkflowKernel.java:874` |
| Drop terminated | `considerDropTerminated` | `DefaultWorkflowKernel.java:913` |
| 审批决策 | `ApprovalNodeExecutor.execute` | `runtime/node/ApprovalNodeExecutor.java:107` |
| 转办/加签/退回/跳审 | `ApprovalNodeExecutor.actionPlannedActions` | `ApprovalNodeExecutor.java:343` |
| 信号生成 | `ApprovalNodeExecutor.signalsFrom` | `ApprovalNodeExecutor.java:428` |
| 签核策略 | `ApprovalPlanner.plan` | `runtime/planner/ApprovalPlanner.java:35` |
| 发起流程 | `WorkflowInstanceService.start` / `startDirect` | `instance/WorkflowInstanceService.java:326 / :382` |
| 编译入口 | `JsonDefinitionCompiler.compileArtifacts` | `definition/compiler/JsonDefinitionCompiler.java:68` |
| 图优化 | `GraphOptimizeStage.apply` | `definition/compiler/pipeline/GraphOptimizeStage.java:46` |
| 路由策略 | `RouteStrategyResolver.byName/byNodeType` | `runtime/route/RouteStrategyResolver.java:75 / :80` |
| 异步落库 | `WriteBuffer.flushBatch` | `writebuffer/WriteBuffer.java:571` |
| 恢复 | `RecoveryOrchestrator.recover` | `recovery/RecoveryOrchestrator.java:97` |

> 行号以当前版本为准；重构后可能偏移，以方法名为准搜索。

---

## 18. 图索引

| # | 图 | 类型 | 内容 |
|---|---|---|---|
| 1 | [系统架构全景](diagrams/01-system-architecture.html) | architecture | 分层、组件职责、依赖关系 |
| 2 | [请求处理流水线](diagrams/02-request-pipeline.html) | workflow | 11 步主链路 |
| 3 | [发起流程](diagrams/03-start.html) | sequence | `POST /instances/start` |
| 4 | [审批通过](diagrams/04-approve.html) | sequence | 签核 → 推进 → ACK |
| 5 | [转交 / 加签](diagrams/05-transfer-addsign.html) | sequence | 任务派生，节点保持待办 |
| 6 | [退回 / 跳审](diagrams/06-reject-jump.html) | sequence | 结束源节点 + 激活目标 |
| 7 | [撤回实例](diagrams/07-withdraw.html) | sequence | 节点作废、实例取消 |
| 8 | [状态机](diagrams/08-state-machine.html) | lifecycle | 实例/节点/终态出口 |
| 9 | [发布定义](diagrams/09-deploy.html) | sequence | 编译流水线 + 注册 |

每张图目录下同时有 `*.visual-check.*.light.png` / `*.dark.png` 截图，便于在 GitHub 直接预览。
HTML 为单文件自包含，双击即可打开；支持缩放、拖动、明暗主题、搜索和聚焦。

---

## 19. 重新生成图

图由 [archify](https://github.com/tt-a1i/archify) 从 `specs/*.json` 生成（需 Node ≥18）：

```bash
# 校验（showcase 质量）
node /path/to/archify/bin/archify.mjs validate <type> specs/01-system-architecture.architecture.json --quality showcase --json

# 交付为自包含 HTML
node /path/to/archify/bin/archify.mjs deliver <type> specs/01-system-architecture.architecture.json diagrams/01-system-architecture.html --quality showcase
```

`specs/` 是图的唯一事实源：改流程先改 specs，再重新交付，避免图与文档漂移。

---

## 20. 一句话总结

> **flowEngine = 不可变编译制品 + 单写者分片 + 纯净节点执行器 + 统一 Token 内核 + WAL 先行。**
> 看懂这五件事，再看任何一条链路都不会迷路。
