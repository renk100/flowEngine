# 模块上下文：人工审批与签核规划 (Approval & Sign Planning)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.runtime.node`, `com.workflow.runtime.planner`  
> **适用审查**: 审批节点执行、会签/或签/比例签、加签转办、退回跳审、任务位图  

---

## 1. 核心组件与职责划分

审批模块是企业人工交互的核心，由三大组件协同实现：

```
ApprovalNodeExecutor (节点执行器)
       │ 1. 任务首发 / 动作分发 / 装配 PlannedAction
       ▼
ApprovalPlanner (签核规划器)
       │ 2. 在 NodeState.copy() 副本上模拟判定策略 (会签/或签/比例签)
       ▼
DefaultPlannedActionApplier (动作落地器)
       │ 3. 将决策意图统一转换为具体的 ChangeSet 变更项 (TaskStatusChange, NewTask 等)
```

---

## 2. 核心工作机制与不变量

### 2.1 首次激活自动建任务 (First Activation Task Seeding)
- 当审批节点首次激活时（`taskCount == 0` 且节点配置持有 `assignees` 列表），`ApprovalNodeExecutor` 自动为每个指派人生成 `TaskInstance`；
- 同时在 `ChangeSet` 中生成对应的 `TASKS_CREATED` 领域事件与初始状态位图；
- 此阶段不触发签核判定，直接返回 `KernelSignal.NONE` 挂起等待人工处理。

### 2.2 状态副本模拟评估 (Simulation on Immutable Copy)
> **代码审查红线**: `ApprovalPlanner.plan()` **严禁**直接修改入参传入的生产 `NodeState`！
- 所有的审批策略推演（如假定当前任务通过后，计算总通过率是否满足阈值）必须在 `state.copy()` 创建的独立副本上进行；
- 只有推演成功且最终确认后，由 `PlannedActionApplier` 产生状态变更。若发生推演冲突或异常，原始状态完全未受污染。

### 2.3 加签门控终态约束 (Add-Sign Gating)
- 无论采用何种签核策略（即使或签已有一人通过，或会签除加签外人员已全部通过），如果当前节点存在尚未处理的加签任务（`hasPendingAddSignTask == true`）：
  - **严禁**将当前节点置为 `APPROVED` 或 `REJECTED`；
  - 必须保持节点为 `PENDING`，返回 `KernelSignal.NONE`，直到加签任务完成。

---

## 3. 转办、加签与关系记录 (Task Relations)

1. **转办 (TRANSFER)**:
   - 源任务标记为 `TRANSFERRED`；
   - 为目标人生成新任务；
   - 在 `task_relation` 表写入一条类型为 `TRANSFER` 的替代关系；
   - 节点保持 `PENDING`，返回 `KernelSignal.NONE`。
2. **加签 (ADD_SIGN)**:
   - 源任务状态保持不变；
   - 为加签人生成新任务；
   - 在 `task_relation` 表写入类型为 `ADD_SIGN` 的记录，位置字段 `position` 必须为 `BEFORE` 或 `AFTER`（其他值必须在 Controller 参数校验期拒绝）；
   - 节点保持 `PENDING`，返回 `KernelSignal.NONE`。

---

## 4. 任务状态 3-Bit 位图高密度编码

- 每个任务的状态并不以单独的大对象保存在节点内存中，而是按照任务序号（Index）编码进 `NodeState.statusBitmap`；
- 每个任务占用 3 个 bit：
  - `000` = PENDING
  - `001` = APPROVED
  - `010` = REJECTED
  - `011` = TRANSFERRED
  - `100` = VOIDED
  - `101` = TIMEOUT_HANDLED
- **优势**: 节点状态极度轻量，内存占用微小，且在 WAL 重放时通过简单位运算即可实现绝对幂等。
