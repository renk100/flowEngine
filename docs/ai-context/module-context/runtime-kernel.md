# 模块上下文：调度内核与执行光标 (Runtime Kernel & Token)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.runtime.kernel`  
> **适用审查**: 工作流核心调度、Token 推进、网关信号处理、自动流转控制  

---

## 1. 核心定位与设计

`com.workflow.runtime.kernel` 是 `flowEngine` 的调度心脏：
- 严格基于光标（`ExecutionToken`）在执行图上的推进与派生驱动流程；
- 贯彻纯内存计算，**严禁在内核内发起数据库访问**；
- 负责控制 Run-to-completion 自动流转的深度防失控机制。

---

## 2. 调度双层分工模型

内核清晰划分为“调度循环层”与“单步执行层”两层：

```
scheduleBranch (单分支自动调度循环)
   │ 负责：chainDepth 递减、loopGuard 自环计数、跨节点自动流转、变量帧透传
   ▼
dispatch (单步节点推进)
   │ 负责：路由到 NodeExecutor、收集局部变更、解释 KernelSignal 驱动 Token
   ▼
[输出 KernelResult 与聚合后的 ChangeSet]
```

### 为什么分两层
- `dispatch` 专注于单节点的输入输出与 Token 位移；
- `scheduleBranch` 封装链深控制、自环防护和分支递归等横切调度逻辑；
- 保证节点执行器不需要理解整个执行图的递归流转，职责高度纯粹。

---

## 3. 五种 KernelSignal 语义与动作

节点执行完毕后，向内核返回唯一的 `KernelSignal`：

| 信号类型 | 核心语义 | 内核对应行为 (`applySignals`) |
|---|---|---|
| `MOVE` | 单光标前移 | `token.moveTo(targetNodeDefKey)`，当前 Token 移至目标节点，继续调度循环 |
| `FORK` | 并行派生分支 | `executionTokenManager.fork(...)`，派生多个子 Token。首个子 Token 承接主线，其余进入并行队列 |
| `JOIN` | 声明汇聚等待 | `applyJoin(...)`，记录当前分支到达记录；若满足汇聚条件则合并 Token 释放下一节点，否则进入 `WAITING` |
| `SPAWN_SCOPE` | 开辟子作用域 | 为内联子流程开辟独立作用域，父 Token 置为 `WAITING`，激活子流程起点 |
| `NONE` | 停止流转 | 不做任何位移（如人工审批等待、撤回作废、条件分支未命中终止） |

---

## 4. Fork / Join 动态计数机制 (防死锁核心)

### 4.1 核心问题
在包容网关（Inclusive Gateway）场景下，连线是有条件命中的。若汇聚网关采用静态入边数（如 3 条入边），而运行时只命中了 2 条分支，第 3 条永远不会到达，导致流程发生**永久挂起死锁**。

### 4.2 动态计数方案
1. **派生登记**: 网关 Fork 时，将**实际命中的分支数**登记在 `ForkGroup` 实体中（Key 为父 Token ID）；
2. **汇聚反查**: 分支到达 Join 节点时，内核通过自身父 Token ID 反查所属 `ForkGroup`，获取真实的 `expectedCount`；
3. **终态剔除 (Drop Terminated)**: 若配置了 `drop_terminated` 策略，分支在流转途中若进入 `REJECTED`, `JUMPED` 或 `VOIDED` 终态，内核触发 `considerDropTerminated`，动态递减该组的 `expectedCount`，确保剩余正常分支依然能够成功完成汇聚！

---

## 5. 链深与循环防护 (Run-to-Completion Guards)

1. **链深限制 (`chainDepth`)**:
   - 一次命令调度会沿着 `MOVE` 自动穿透无需人工干预的节点（如自动任务、网关）；
   - 每次跳转 `chainDepth` 减 1；一旦耗尽（达到 0），强制暂停自动流转，保护 Worker 线程不被无限长的任务链独占。
2. **自环防护 (`loopGuard`)**:
   - 针对设计有退回重试或循环节点的流程，内核维护 `loopGuard` 计数器；
   - 仅对自环与回路累加，一旦超过配置阈值，立即抛出 `LoopGuardExceededException` (`WF-2201`)，阻断死循环。
