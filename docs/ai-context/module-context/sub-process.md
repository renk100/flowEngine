# 模块上下文：子流程与多实例 (Sub-Processes & Multi-Instance)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.runtime.subprocess`, `com.workflow.runtime.node`  
> **适用审查**: 子流程执行、多实例循环、跨实例父子协调、子流程恢复重试  

---

## 1. 两种子流程执行模式

`flowEngine` 支持两种维度的子流程机制：

### 1.1 内联片段模式 (Inline Scope)
- **机制**: 在当前实例的 Token 树内部开辟一个子作用域（`ScopeType.SUB_PROCESS`）；
- **行为**: `SubProcessNodeExecutor` 发出 `KernelSignal.SPAWN_SCOPE`，父 Token 状态置为 `WAITING` 并挂起；子 Token 在独立的作用域内推进；
- **完成**: 当子作用域内所有分支均到达子流程 END 节点后，内核触发 `ScopeCompletion`，唤醒父 Token 继续向下游推进。

### 1.2 独立实例模式 (Independent Instance via SubProcessCoordinator)
- **机制**: 子流程作为完全独立的 `ProcessInstance` 启动（具备独立的 `instanceId` 和分片队列）；
- **行为**: `SubProcessCoordinator` 负责父子实例关系的登记，在 `process_instance` 表记录 `parent_process_instance_id` 与 `parent_activity_id`；
- **完成通知**: 子流程终态时，生成 `SUB_PROCESS_COMPLETED` 领域事件，通过 Outbox 机制异步由 `SubProcessCompletionListener` 投递 `SUB_PROCESS_RESUME` 命令给父实例所在的 Worker 队列。

---

## 2. 嵌套深度硬约束 (Subprocess Max Depth)

- **配置**: `workflow.subprocess-max-depth: 8`（默认最大 8 层）；
- **目的**: 彻底防止业务配置人员通过自引用子流程形成无限递归创建实例，耗尽数据库主键与系统内存；
- **规则**: `process_instance.sub_process_depth` 逐层递增，超出上限时系统直接抛出异常拒绝启动。

---

## 3. 跨实例协调与恢复竞态处理 (Race Condition Resilience)

在独立实例模式中，存在经典的异步并发竞态：
- **竞态场景**: 子流程执行极快，子流程在自己的分片 Worker 上瞬间执行完成并触发完成事件；而此时父流程创建子流程关系的数据库写入尚在 `WriteBuffer` 队列中未正式刷盘；
- **容错设计**: `SubProcessCompletionListener` 接收到恢复命令后，若在父实例或数据库中暂未查到子流程关系行，**严禁直接丢弃或判定失败**；系统设计了有界退避延迟重试机制，等待父流程刷盘完成后自动恢复父流程光标，避免父流程永久卡死在 `WAITING` 状态。
