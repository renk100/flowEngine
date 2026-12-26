# 架构总览

本文只描述当前仓库已存在的实现。路径相对于 `src/main/java/com/workflow`。

![运行时总体架构](diagrams/01-system-architecture.svg)

## 模块职责

| 模块 | 主要位置 | 职责 |
| --- | --- | --- |
| API 与应用服务 | `api`、`instance` | 接收启动、审批、查询、个人工作台（`/api/v1/my/**`）、表单与版本升级请求，建立命令和一致性约定 |
| 表单建模与提交 | `form` | 不可变版本化表单（`form_definition`）、温层修订（`form_data`/`form_data_head`）、路径裁剪投影、`HIDDEN` 剥离与会签三方合并 |
| 定义编译与升级 | `definition/compiler`、`definition/model`、`definition/upgrade` | 发布期编译校验、`USED_ONLY` 引用分析、版本差异对比与在途实例 5 步变量回填升级 |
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
| `WriteBuffer` / `MyBatisStorageSink` | 将已 durable 的 ChangeSet 聚合并真实写库（含表单修订与定义重绑定） |
| `FormSubmissionCoordinator` | 连接表单 Schema、计算字段重算、路径裁剪投影、节点字段权限与会签三方合并 |
| `DefinitionUpgradeService` | 幂等/租约管理在途实例升级任务，在调用线程分派分片单写者完成原子重绑定与 5 步变量回填 |
| `RecoveryOrchestrator` | 从 checkpoint 之后选择 WAL 幂等重放 |

## 不变量

- 同一实例不能因追求批量或并行而失去顺序。
- 定义专属配置来自当前命令携带的 `CompiledDefinition`，不能成为共享执行器可变状态。
- 异步成功必须有 durable 恢复依据；MySQL 与 WAL 之间的重放必须幂等。
- 缓存加速读取，不能成为权威流程状态的唯一副本。
- 温层大表单正文（`form_data`）不进入 WAL，WAL 仅携带轻量的 `FormRevisionChange(revisionId)`；`task_read_state` 直写 DB，按 `(tenant_id, user_id, task_id)` 隔离。
