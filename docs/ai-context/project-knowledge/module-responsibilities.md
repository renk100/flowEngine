# 模块职责与边界目录 (Module Responsibilities & Boundaries)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 核心模块清单与物理路径

项目所有源码根植于 `src/main/java/com/workflow`，分为以下核心功能模块：

| 模块包名 | 核心职责 | 关键类 / 接口 |
|---|---|---|
| `api` | HTTP REST 控制器、请求/响应 DTO、全局异常映射 | `ApprovalController`, `WorkflowInstanceController`, `WorkflowExceptionHandler` |
| `definition` | 流程定义 DSL 编译、AST 分析、语义校验、执行图优化与注册表 | `JsonDefinitionCompiler`, `CompiledDefinition`, `InMemoryProcessDefinitionRegistry` |
| `instance` | 流程实例查询、实例服务、快速直连启动 (`startDirect`) | `WorkflowInstanceService`, `InstanceQueryService`, `MyBatisWorkflowInstanceRepository` |
| `resolver` | 任务路由反查、分片 Hash 计算、多级路由索引 (本地 LRU + Redis) | `DefaultCommandResolver`, `AsyncRouteIndex`, `RedisRouteIndex` |
| `runtime/worker` | 虚拟分片串行队列、分片单写者调度、工作线程池管理 | `SerialShardExecutor`, `CommandExecutionQueue` |
| `runtime/kernel` | 调度内核主循环、Token 树生命周期推进、信号分发、动态 Join 判定 | `DefaultWorkflowKernel`, `KernelCommandSubmitter`, `ExecutionToken` |
| `runtime/node` | 各类型节点执行器（审批/网关/起始/结束/子流程/多实例）、执行器路由 | `ApprovalNodeExecutor`, `GatewayNodeExecutor`, `DefinitionScopedNodeExecutorRouter` |
| `runtime/route` | 节点流向决策策略（排他/并行/包容/汇聚/起始）、出线条件评估 | `RouteStrategy`, `ParallelRouteStrategy`, `ExclusiveRouteStrategy`, `JoinRouteStrategy` |
| `runtime/planner` | 审批签核策略（会签/或签/比例签）、副本状态模拟判定 | `ApprovalPlanner`, `CountersignStrategy`, `OrSignStrategy`, `PercentageSignStrategy` |
| `runtime/subprocess`| 子流程协调器、内联 Scope 与独立子流程实例关联追踪 | `SubProcessCoordinator`, `SubProcessResolverRegistry` |
| `runtime/cache` | 运行时读已之写 L1 缓存、活动节点状态容器、待办 Feed 索引 | `L1ExecutionTokenCache`, `NodeStateContainerManager`, `PendingTaskFeed` |
| `changeset` | 不可变状态变更原子信封及细粒度 Mutation 实体 | `ChangeSet`, `TaskStatusChange`, `NodeStatusChange`, `EventChange` |
| `wal` | Write-Ahead Log 追加写、文件日志管理、LSN 分配、Group Commit 通道 | `WalGroupCommitDispatcher`, `WalGroupCommitChannel`, `FileWalRepository` |
| `writebuffer` | 异步批量写入缓冲区、刷盘调度器、存储落地适配器 | `WriteBuffer`, `MyBatisStorageSink`, `AsyncPipelineCommitter` |
| `recovery` | 启动期崩溃恢复编排、WAL 补写回放、Join 半汇聚状态重建 | `RecoveryOrchestrator` |
| `event` | 事务后事件 Outbox 扫描、租约获取（Skip Locked）、异步解耦派发 | `EventDispatcher`, `SubProcessCompletionListener` |
| `job` | 轻量级延迟作业调度、超时检查、租约回收与重试 | `JobScheduler`, `TimeoutJobHandler` |
| `identity` / `ownership` | 多节点集群分片归属计算、心跳租约、操作人权限白名单策略 | `ModuloShardOwnership`, `NodeHeartbeatService`, `PermissionPolicy` |
| `infra` | 底层通用设施：Snowflake ID 生成器、Redis 模板配置、数据库压力采样 | `SnowflakeGenerator`, `RedisIdempotencyStore`, `DatabasePoolPressure` |
| `persistence` | 数据库实体（Entity）与 MyBatis 映射器（Mapper） | `ProcessInstanceEntity`, `TaskInstanceEntity`, `NodeAggregateMapper` 等 |

---

## 2. 模块调用关系与依赖矩阵

```
                ┌───────────────────────────────┐
                │          api 接入层           │
                └──────────────┬────────────────┘
                               │
            ┌──────────────────┴──────────────────┐
            ▼                                     ▼
┌────────────────────────┐             ┌────────────────────────┐
│     instance 服务层    │             │   resolver 路由补全    │
└───────────┬────────────┘             └───────────┬────────────┘
            │                                      │
            └──────────────────┬───────────────────┘
                               ▼
                ┌───────────────────────────────┐
                │  runtime/worker (分片单写者)  │
                └──────────────┬────────────────┘
                               ▼
                ┌───────────────────────────────┐
                │ runtime/kernel (Submit/Kernel)│
                └───────┬───────────────┬───────┘
                        │               │
        ┌───────────────┘               └───────────────┐
        ▼                                               ▼
┌───────────────────────────────┐       ┌───────────────────────────────┐
│     runtime/node & route      │       │     definition (不可变蓝图)   │
└───────────────┬───────────────┘       └───────────────────────────────┘
                │
                ▼ (输出 ChangeSet 信封)
┌───────────────────────────────────────────────┐
│               wal (日志先行持久化)             │
└───────────────────────┬───────────────────────┘
                        ▼
┌───────────────────────────────────────────────┐
│            writebuffer (异步批量刷库)         │
└───────────────────────┬───────────────────────┘
                        ▼
┌───────────────────────────────────────────────┐
│          persistence (MySQL 表落库)           │
└───────────────────────┬───────────────────────┘
                        ▼
┌───────────────────────────────────────────────┐
│              event (Outbox 异步派发)          │
└───────────────────────────────────────────────┘
```

---

## 3. 严格禁止的跨模块违规耦合 (Prohibited Couplings)

AI Reviewer 在审核变更时，凡出现以下跨模块反模式，必须判定为严重缺陷：

1. **执行层直接依赖持久层 Mapper**:
   - `runtime/kernel/*`, `runtime/node/*`, `runtime/route/*`, `runtime/planner/*` 中**严禁引入** `persistence/mapper/*`。
   - 所有数据变更必须以 `ChangeSet` 中的变更记录（如 `TaskStatusChange`、`NodeStatusChange`、`NewTask`）形式输出。

2. **路由与分片绕过 (Bypassing Shard Routing)**:
   - 任何针对已有实例的写操作（审批、转办、加签、退回、跳审、撤回），**必须**先经过 `DefaultCommandResolver` 解析实例，并提交给 `SerialShardExecutor`。
   - 只有符合无竞争条件的新建实例请求（在开启 `async-start-bypass-worker: true` 时），允许经由 `startDirect` 直达内核。严禁其他任何业务操作绕过分片排队。

3. **定义编译期与运行期交叉依赖**:
   - `definition/compiler` 是独立的纯算法编译器，严禁依赖运行时上下文（如当前用户信息、数据库连接或线程池）。
   - 运行期只允许读取 `definition/model/CompiledDefinition` 的只读结构，严禁在运行期反向修改其内部集合。

4. **存储落库层理解业务语义**:
   - `writebuffer/MyBatisStorageSink` 仅负责按照类型拆解 `ChangeSetBatch` 并执行原生批量 SQL（Insert / Update）。
   - 严禁在 `MyBatisStorageSink` 内部添加关于“如果是会签则如何写库”或“如果超比例则触发后续流转”的业务条件分支。

---

## 4. 接口设计与扩展契约

1. **新增节点类型扩展规范**:
   - 在 `common/enums/NodeType.java` 增加枚举；
   - 实现 `runtime/node/NodeExecutor` 接口；
   - 在 `runtime/node/DefinitionScopedNodeExecutorRouter` 注册 `NodeType -> NodeExecutor` 单例映射；
   - 保证实现类为**无状态单例**（内部不得声明实例级可变成员变量）。

2. **新增网关流向策略扩展规范**:
   - 实现 `runtime/route/RouteStrategy` 接口；
   - 在 `runtime/route/RouteStrategyResolver` 注册策略名；
   - 策略的 `resolve(RouteContext ctx)` 必须是**纯函数**：给定相同的变量帧与连线定义，必须输出确定的 `RouteDecision`，且不得产生任何外部副作用。
