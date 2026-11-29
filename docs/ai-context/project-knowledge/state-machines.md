# 状态机与生命周期模型 (State Machines & Lifecycle)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 四层状态机模型总览

`flowEngine` 采用严格分层的四层状态机架构，分别管理实例、节点聚合、具体任务与运行时光标：

```
[流程实例 ProcessInstance]
       │ 1:N 拥有
       ▼
[节点聚合 NodeAggregate]
       │ 1:N 拥有
       ▼
[任务实例 TaskInstance]

[并发协同轨道]
       │ 驱动
       ▼
[执行光标 ExecutionToken (Token 树)]
```

---

## 2. 状态枚举与编码定义

### 2.1 流程实例状态 (`ProcessInstance.status`)

| 状态枚举 | 数值 | 类别 | 描述 |
|---|---|---|---|
| `RUNNING` | `0` | 活动态 | 实例已创建并受理，正在流转或等待人工处理 |
| `COMPLETED` | `1` | 终态 | 流程全部分支均到达 END 且全部 Token 完成 |
| `TERMINATED` | `2` | 终态 | 发生不可恢复异常或自环循环次数超限 (`LoopGuardExceededException`) |
| `CANCELED` | `3` | 终态 | 实例被发起人主动撤回 (`WITHDRAW`) |
| `REJECTED` | `4` | 终态 | 流程在终态出口被彻底驳回作废 |

### 2.2 节点聚合状态 (`NodeAggregate.status`)

| 状态枚举 | 数值 | 类别 | 描述 |
|---|---|---|---|
| `PENDING` | `0` | 活动态 | 节点处于待办处理中，等待一个或多个处理人动作 |
| `APPROVED` | `1` | 终态 | 节点通过签核策略判定，正常完成并通过 |
| `REJECTED` | `2` | 终态 | 节点被驳回，未通过签核 |
| `JUMPED` | `3` | 终态 | 节点因跳审或退回被异常跳过 |
| `VOIDED` | `4` | 终态 | 节点因实例撤回或条件未命中被作废 |

### 2.3 任务实例状态 (`TaskInstance.status`)

| 状态枚举 | 数值 | 3-bit 位图编码 | 类别 | 描述 |
|---|---|---|---|---|
| `PENDING` | `0` | `000` | 活动态 | 等待对应处理人审批 |
| `APPROVED` | `1` | `001` | 终态 | 处理人同意通过 |
| `REJECTED` | `2` | `010` | 终态 | 处理人驳回 |
| `TRANSFERRED` | `3` | `011` | 终态 | 任务已被转交给他人处理（生成新任务） |
| `VOIDED` | `4` | `100` | 终态 | 任务被作废（或签其他人员通过、撤回等） |
| `TIMEOUT_HANDLED` | `5` | `101` | 终态 | 任务超时并已完成超时动作处理 |

> **位图压缩机制**: `NodeState.statusBitmap` 使用 3-bit 对节点下每个任务的状态进行高密度位图压缩编码。该设计保证在 WAL 重放和内存 Hydrate 时具备极高的吞吐与绝对幂等性。

### 2.4 执行光标状态 (`ExecutionToken.tokenState`)

| 状态枚举 | 类别 | 描述 |
|---|---|---|
| `ACTIVE` | 活动态 | 光标正在被调度执行或准备沿流向推进 |
| `WAITING` | 等待态 | 显式等待外部事件（如 Join 汇聚未达阈值、父流程等待子流程完成） |
| `JOINING` | 汇聚中 | 分支光标已到达汇聚网关并已登记到达记录，等待其他兄弟分支 |
| `COMPLETED` | 终态 | 光标已成功到达 END 节点或汇聚完成被合并吸收 |
| `CANCELED` | 终态 | 分支光标因异常流转、驳回或作废被丢弃 |

---

## 3. 合法状态迁移与禁止迁移矩阵

### 3.1 流程实例迁移图
```
[START] ──▶ RUNNING ──┬──▶ COMPLETED (正常完成)
                      ├──▶ CANCELED  (撤回)
                      ├──▶ REJECTED  (彻底驳回)
                      └──▶ TERMINATED(异常终止)
```
- **受控例外（仅 `RECALL`）**: 常规正向操作严禁改写终态（由 `WF-3202` 与 CAS 阻止）；仅 `RecallService` 执行动作级撤回时，若 Root 流程配置 `allowRecallAfterComplete = true`（默认 `false`），或子流程终态撤回且父流程允许回滚，允许受控执行 `COMPLETED` / `REJECTED -> RUNNING` 复活（同步清空 `finished_at`）。

### 3.2 节点聚合迁移图
```
[ACTIVATED] ──▶ PENDING ──┬──▶ APPROVED (签核通过)
                          ├──▶ REJECTED (签核驳回)
                          ├──▶ JUMPED   (跳审/退回)
                          └──▶ VOIDED   (撤回/作废)
```
- **受控逆向重开**: 常规操作离开 `PENDING` 即不可逆；仅 `RecallService` 校验下游未触碰后，允许在同事务 `MyBatisStorageSink` 按序重开源节点（`APPROVED`/`REJECTED`/`JUMPED -> PENDING`、不作废待办）及还原任务状态（`-> PENDING` 并清空 `finished_at`）。

### 3.3 子流程关系与撤回台账状态（`sub_process_relation` / `action_recall_record`）
- `sub_process_relation`: 父节点动作级撤回级联取消未操作子流程时进入 `RECALLED`（不再参与汇聚或被 `markTerminal` 覆盖）；子流程终态撤回复活并回滚父流程至 `WAITING` 时，通过 `"REOPENED"` 语义执行 `resetToCreated`（`COMPLETED`/`TERMINATED`/`FAILED -> CREATED` 并清空 `completed_at`）。
- `action_recall_record`（DDL `V21__action_recall_record.sql`）: 记录可撤回动作快照（`ACTIVE -> RECALLED`）。

---

## 4. 关键生命周期判定不变量

### 4.1 实例完成判定规则 (Instance Completion Invariant)
在调度内核中，判断一个流程实例是否达到 `COMPLETED`，**绝不仅仅**取决于当前执行的节点是否是 END 节点，而是必须严格满足以下三要素：

$$\text{All Tokens} \in \{\text{COMPLETED}, \text{CANCELED}\} \quad \land \quad \text{Count}(\text{ACTIVE} \cup \text{WAITING} \cup \text{JOINING}) = 0$$

- **原因**: 流程可能存在并行分支（Parallel Fork）或并发子流程。若某一个分支率先走到 END 节点，而其他并行分支尚有处于 `ACTIVE` 或 `WAITING` 状态的 Token，**严禁将实例标记为 COMPLETED**！否则会导致其余并发分支被强行中断。

### 4.2 WAITING 状态的显式性
- 等待不是隐藏的“无操作”，而是 `ExecutionToken` 的显式持久化状态（`WAITING`）；
- 处于 `WAITING` 状态的 Token 会被排除在自动流转分支外，但会显式阻止实例提前结束；
- 只有对应的唤醒信号（如所有 Join 分支到齐、子流程完成事件投递）到达时，Token 才会由 `WAITING` 重新变为 `ACTIVE`。
