# 系统架构与分层设计 (Architecture & Layering)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 架构全景与分层模型

`flowEngine` 采用严格单向依赖的流水线架构。请求从 HTTP 入口到底层存储经历 11 个标准处理阶段：

```
[调用方客户端]
       │ HTTP / REST
       ▼
1. 接入层 (API Controller)
       │ 参数绑定、基础校验
       ▼
2. 幂等守卫 (IdempotencyGuard)
       │ commandId + payloadHash 去重与结果复用
       ▼
3. 命令路由补全 (DefaultCommandResolver)
       │ taskId -> instanceId / nodeId 补全，计算分片 Hash
       ▼
4. 分片串行执行器 (SerialShardExecutor)
       │ 4096 虚拟分片 FIFO 队列，单写者 CAS 调度
       ▼
5. 提交校验器 (KernelCommandSubmitter)
       │ 水合 ExecutionToken 与 NodeState，权限与状态前置校验
       ▼
6. 流程调度内核 (DefaultWorkflowKernel)
       │ dispatch 推进节点，applySignals 解释流向信号 (MOVE/FORK/JOIN/SCOPE)
       ▼
7. 节点语义与路由 (NodeExecutor & RouteStrategy)
       │ 纯内存评估业务规则与出线决策，产出 ChangeSet + KernelSignal
       ▼
8. 原子信封汇聚 (ChangeSet Consolidation)
       │ 汇总当前节点、流转轨迹、变量、事件与 Token 快照
       ▼
9. WAL 先行持久化 (DurableCommitter / WalGroupCommitDispatcher)
       │ fsync 刷盘保证持久化 -> 向客户端返回 HTTP 200 (ACK)
       ▼
10. 异步批量落库 (WriteBuffer & MyBatisStorageSink)
       │ 分片或跨分片攒批，低频高效写入 MySQL，推进 Checkpoint
       ▼
11. 领域事件派发 (EventDispatcher)
       │ 读取 event_outbox 异步通知外部系统 (保证只投递已持久化事件)
```

---

## 2. 各层职责边界（做什么 / 严禁做什么）

| 层次 / 组件 | 核心职责 (Must Do) | **严禁行为 (Strict Invariants)** | 核心类位置 |
|---|---|---|---|
| **接入层 (Controller)** | DTO 绑定、JSR-303 参数校验、统一异常映射与 HTTP 状态码转换 | **严禁**包含业务决策逻辑；**严禁**直接注入并调用 Mapper 访问数据库 | `api/controller/*` |
| **幂等守卫 (IdempotencyGuard)** | 基于 `commandId` + `payloadHash` 识别重试与冲突；复用成功结果 | **严禁**校验业务合法性；**严禁**修改命令内容 | `infra/idempotent/IdempotencyGuard.java` |
| **命令路由 (CommandResolver)** | 根据 `taskId` 反查任务归属，补全 `instanceId` 和 `nodeId`，定位分片 | **严禁**在此层执行状态流转与业务动作 | `resolver/DefaultCommandResolver.java` |
| **分片执行器 (SerialShardExecutor)** | 维持 4096 虚拟分片队列，保证同一实例内部绝对 FIFO 串行 | **严禁**感知具体节点类型；**严禁**执行跨分片阻塞同步等待 | `runtime/worker/SerialShardExecutor.java` |
| **提交校验器 (Submitter)** | 加载 Token/NodeState 运行态，校验实例/节点终态与权限，装配 `NodeExecutionCommand` | **严禁**自行执行节点跳转与推进运算 | `runtime/kernel/KernelCommandSubmitter.java` |
| **流程内核 (WorkflowKernel)** | 单步调度（`dispatch`）、循环推进（`scheduleBranch`）、解释信号驱动 Token 树变更 | **严禁**访问数据库；**严禁**直接创建业务任务；**严禁**硬编码业务规则 | `runtime/kernel/DefaultWorkflowKernel.java` |
| **节点执行器 (NodeExecutor)** | 纯函数式决策：产出局部 `ChangeSet` 与流向 `KernelSignal` | **严禁**访问数据库；**严禁**直接操作 Token 树；**严禁**跨节点直接写库 | `runtime/node/*` |
| **路由策略 (RouteStrategy)** | 读取只读 `RouteContext`，评估网关条件并决定目标分支与 `joinCounted` 标记 | **严禁**持有任何跨请求可变状态（必须为无状态纯函数） | `runtime/route/*` |
| **持久化管道 (WAL / WriteBuffer)** | 管理追加写日志（LSN）、组提交（Group Commit）以及批量刷新 MySQL | **严禁**解析业务语义；**严禁**根据业务字段做分流 | `wal/*`, `writebuffer/*` |
| **事件外发 (EventDispatcher)** | 轮询 `event_outbox` 表，批量安全投递已落库的领域事件 | **严禁**在事务未提交前投递事件；**严禁**阻塞核心调度线程 | `event/EventDispatcher.java` |

---

## 3. 依赖方向与分层隔离规则

在代码审查中，必须对以下依赖违规直接报错或标记阻止（`BLOCK`）：

1. **下层严禁依赖上层 (No Inverted Dependencies)**:
   - `runtime` 严禁依赖 `api` 或 `resolver`；
   - `definition/compiler` 严禁依赖 `runtime`（定义编译必须是独立的通用子系统）；
   - `wal` 和 `writebuffer` 严禁依赖业务领域实现（如审批、网关、路由策略）。

2. **零数据库渗透内核 (Zero Database Access in Execution Core)**:
   - `DefaultWorkflowKernel`、`ApprovalNodeExecutor`、`GatewayNodeExecutor`、`RouteStrategy` 及其下属策略类中，**绝对严禁**注入任何 MyBatis Mapper 或 Spring `JdbcTemplate`。
   - 所有运行时必需的数据必须在进入内核前水合（Hydrate），执行结果统一通过 `ChangeSet` 输出。

3. **编译制品只读性 (Immutability of Compiled Artifacts)**:
   - `CompiledDefinition` 及其子对象（`ExecutionGraph`、`RouteTable`、`JoinDependency`、`CapabilityTable`）在运行期间必须是绝对不可变的只读快照。
   - 严禁向其添加可变 Setter、共享计数器或可变 Map。

---

## 4. 调用链深度与结构复杂度约束

1. **禁止冗余透传层与胶水代码 (No Pass-Through Wrappers)**:
   - 方法调用链不应存在纯粹透传参数、无任何校验/转换/行为增益的“夹心层”。
   - 若引入新的服务接口，必须具备明确的领域边界，避免无意义的接口与实现 1:1 空封装。

2. **禁止在分片 Worker 内部产生同步远程调用链爆炸**:
   - `SerialShardExecutor` 的 Worker 线程是系统的核心吞吐资源（默认 32 个线程服务 4096 分片）。
   - 在 Worker 线程执行链路内（`drainOne` 内部），**严禁**调用耗时不可控的外部 HTTP 接口、同步 RPC 或阻塞式网络请求。
   - 外部系统交互必须通过 `event_outbox` 或异步作业解耦。

3. **运行至完成 (Run-to-completion) 的有界性**:
   - 调度内核在一次提交中支持自动穿透无人工节点（审批完成 -> 网关决策 -> 激活下一审批节点）。
   - 该自动链受 `chainDepth`（默认每跳递减，初值通常 8）和 `loopGuard`（自环计数保护）严格门控，防止坏定义导致线程栈溢出或无限死循环。
