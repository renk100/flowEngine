# 跨模块业务规则与领域约束 (Business Rules & Domain Invariants)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 七类核心业务操作语义

`flowEngine` 对人工审批节点定义了 7 种标准原子操作：

| 操作名称 | 语义与目标 | 源任务状态流转 | 源节点状态流转 | 输出内核信号 | 是否激活下一节点 |
|---|---|---|---|---|---|
| `APPROVE` | 审批人同意，触发签核策略计算 | `PENDING -> APPROVED` | 策略满足则 `APPROVED`；未满足保持 `PENDING` | 满足则 `MOVE`/`FORK`；未满足则 `NONE` | 满足策略时激活 |
| `REJECT` | 审批人驳回，触发签核策略计算 | `PENDING -> REJECTED` | 策略满足则 `REJECTED`；未满足保持 `PENDING` | 满足则 `MOVE` (驳回线) 或 `NONE` | 视驳回连线配置而定 |
| `TRANSFER` | 转交当前任务给他人处理 | `PENDING -> TRANSFERRED` | 保持 `PENDING` 不变 | `NONE` | 否（仅派生新待办任务） |
| `ADD_SIGN` | 增加加签人协同审批 (前加签/后加签) | 保持 `PENDING` 不变 | 保持 `PENDING` 不变 | `NONE` | 否（仅派生新加签任务并记录关系） |
| `REJECT_TO_NODE` | 退回至指定前序历史节点 | `PENDING -> REJECTED` | `PENDING -> JUMPED` | `MOVE targetNodeDefKey` | 是（激活指定目标节点） |
| `JUMP_TO_NODE` | 特权跳审至流程任意指定节点 | `PENDING -> VOIDED` | `PENDING -> JUMPED` | `MOVE targetNodeDefKey` | 是（激活指定目标节点） |
| `WITHDRAW` | 发起人主动撤回审批 | 当前节点所有未决任务 `-> VOIDED` | `PENDING -> VOIDED` | `NONE` | 否（实例置为 `CANCELED` 终态） |
| `RECALL` | 原操作人撤回 `APPROVE`/`REJECT`/`TRANSFER`/`ADD_SIGN`/`REJECT_TO_NODE`/`JUMP_TO_NODE` | 源任务还原 `PENDING`（同步作废未处理派生任务） | 跨节点/终态时重开为 `PENDING` | 逆向台账恢复 | 仅恢复源节点/回退子流程，或按配置复活终态 |

---

## 2. 签核策略判定规则 (Sign Strategies)

签核策略由 `ApprovalPlanner` 在 `NodeState.copy()` 独立副本上模拟判定，不直接修改实体。支持三种策略：

### 2.1 会签 (COUNTERSIGN)
- **通过条件**: 该节点下**全部**任务均达到 `APPROVED` 状态，节点判定为 `APPROVED`。
- **一票否决**: 任一任务被 `REJECTED`，节点立刻判定为 `REJECTED`，无需等待其余人员。
- **未达条件**: 只要存在 `PENDING` 任务且无 `REJECTED`，节点保持 `PENDING`，信号为 `NONE`。

### 2.2 或签 (OR_SIGN)
- **一票通过**: 任一任务被 `APPROVED`，节点立刻判定为 `APPROVED`，其余待办自动作废（`LATE_VOID`）。
- **全部否决**: 该节点下**所有**任务均已处理且无一人通过时，节点判定为 `REJECTED`。
- **未达条件**: 尚有待办且无人通过时，节点保持 `PENDING`。

### 2.3 比例签 (PERCENTAGE)
- **通过条件**: `APPROVED 任务数 / 任务总数 >= threshold`，节点立刻判定为 `APPROVED`。
- **否决条件**: `(已通过数 + 剩余未处理数) / 任务总数 < threshold`（即数学上已无达标可能）或全部完成仍未达标，节点判定为 `REJECTED`。

---

## 3. 必须绝对遵守的业务不变量 (Business Invariants)

在进行代码审查时，必须将破坏以下不变量的代码标记为严重缺陷（`BLOCK` / `REQUEST_CHANGES`）：

### 3.1 加签任务终态门控不变量 (Add-Sign Gating Invariant)
> **原则**: 只要当前节点存在未完成的加签任务（`hasPendingAddSignTask == true`），节点**严禁**进入任何终态（`APPROVED` / `REJECTED`），即使当前普通任务已满足签核策略阈值！
- **背景与原因**: 若加签审批人尚未表态，原审批人通过若直接触发节点终态，将导致加签人的意见被静默丢弃并跳过。
- **代码保障点**: `ApprovalPlanner.plan()` 在执行最终决策前，必须显式检查加签任务状态。

### 3.2 任务操作幂等与单次有效性不变量
> **原则**: 正常正向链路中一个任务（`TaskInstance`）离开 `PENDING` 后不可再重复执行正向动作；受控的动作级撤回（`RECALL`）是唯一允许将源任务还原为 `PENDING` 的路径。
- 重复提交同一任务时：
  - 若 `commandId` 相同且入参一致，幂等守卫直接返回历史执行结果；
  - 若尝试用新操作覆盖已完成任务，必须抛出 `WorkflowNodeTerminalException` (`WF-3203`) 拒绝执行，严禁更新已有非 `PENDING` 任务；
  - 发起 `/tasks/{taskId}/recall` 时，由 `RecallService` 校验非 0 原操作人匹配、无不可逆副作用及下游未触碰（合并 `PendingChangeStore` 未刷盘子流程关系视图）后执行回滚；跨父子实例撤回若第二阶段失败自动执行逆向补偿恢复，不满足条件抛出 `RecallNotAllowedException` (`WF-3204`)。

### 3.3 实例终态冻结与受控复活不变量
> **原则**: 当流程实例处于终态（`COMPLETED`, `CANCELED`, `TERMINATED`, `REJECTED`）时，默认彻底冻结；仅动作级撤回（`RECALL`）在满足条件时允许 `COMPLETED`/`REJECTED -> RUNNING` 复活。
- 正常审批/流转命令必须拒绝针对终态实例的操作（抛出 `WorkflowInstanceTerminalException`，错误码 `WF-3202`）；
- Root 流程处于终态时，仅当流程定义配置 `allowRecallAfterComplete = true`（默认 `false`）才允许最后一步动作人撤回复活；子流程到达终态并恢复父流程后，若父流程下游未动（或可级联复活），`RECALL` 可回滚父流程至 `WAITING` 并复活子流程；
- 实例终态时，若存在任何残留的 `PENDING` 任务，必须在同一个 `ChangeSet` 中被统一置为 `VOIDED`。

### 3.4 动态 Join Count 汇聚不变量
> **原则**: 汇聚网关（Join）**绝对严禁**使用编译期静态入边数作为等待阈值！
- **死锁原因**: 当上游存在包容网关（Inclusive Gateway）时，部分条件分支可能在运行时未被激活；若 Join 静态等待全部入边，流程将永久挂起卡死。
- **正确机制**:
  1. 上游网关 Fork 时，将实际激活的分支数量登记到对应父 Token 的 `ForkGroup`；
  2. Join 网关到达时，反查 `ForkGroup` 获得动态期望计数（`expectedCount`）；
  3. 当配置 `DROP_TERMINATED` 策略时，若某分支提前进入终态（如分支被单边驳回或作废），该分支需从 `expectedCount` 中剔除，允许 Join 网关提前放行。

### 3.5 操作人身份与授权约束 (Operator Authorization)
- 命令携带的 `operatorId` 必须与待办任务的 `assigneeId` 匹配，或者处于系统白名单内（配置项 `workflow.permission.allowed-operator-ids`）；
- 发起新实例需经过 `PermissionPolicy.checkCanStart()` 检查；
- 严禁任何用户通过越权篡改 `taskId` 操作属于其他用户的待办任务。
