# 架构总览

本文只描述当前仓库已存在的实现。路径相对于 `src/main/java/com/workflow`。

![运行时总体架构](diagrams/01-system-architecture.svg)

## 模块职责

| 模块 | 主要位置 | 职责 |
| --- | --- | --- |
| API 与应用服务 | `api`、`instance` | 接收启动、审批、查询等请求，建立命令和一致性约定 |
| 定义编译 | `definition/compiler`、`definition/model` | 发布期编译和校验，生成 `CompiledDefinition` |
| 路由与执行 | `resolver`、`runtime/worker`、`runtime/kernel`、`runtime/node`、`runtime/token` | 按实例路由、保证实例内顺序、推进节点状态 |
| 节点语义 | `runtime/node`、`runtime/subprocess` | 审批、网关、自动任务、子流程、会签 |
| 持久化 | `wal`、`writebuffer`、`persistence` | WAL、批量落库、checkpoint 与存储适配 |
| 恢复与事件 | `recovery`、`event` | WAL replay、运行态重建、持久化后事件 |
| 集群能力 | `runtime/ownership`、`identity`、`infra/redis` | 节点归属、心跳、共享路由和缓存 |

## 关键协作对象

| 类 / 组件 | 职责 |
| --- | --- |
| `JsonDefinitionCompiler` | 将 DSL 编译为高效、可校验的定义快照 |
| `DefaultCommandResolver` | 将实例命令解析到正确的执行位置 |
| `SerialShardExecutor` | 同实例 FIFO，跨实例并行 |
| `DefaultWorkflowKernel` | 调度节点执行、解释信号推进 Token，形成 ChangeSet |
| `DefinitionScopedNodeExecutorRouter` | 将 `NodeType` 映射到可复用的 NodeExecutor |
| `AsyncPipelineCommitter` | 编排 WAL durable 与异步落库 |
| `WalGroupCommitDispatcher` | 聚合 WAL append/flush |
| `WriteBuffer` / `MyBatisStorageSink` | 将已 durable 的 ChangeSet 聚合并真实写库 |
| `RecoveryOrchestrator` | 从 checkpoint 之后选择 WAL 幂等重放 |

## 不变量

- 同一实例不能因追求批量或并行而失去顺序。
- 定义专属配置来自当前命令携带的 `CompiledDefinition`，不能成为共享执行器可变状态。
- 异步成功必须有 durable 恢复依据；MySQL 与 WAL 之间的重放必须幂等。
- 缓存加速读取，不能成为权威流程状态的唯一副本。
