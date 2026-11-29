# AI Context 索引与知识导航库 (AI Context Index)

> **知识库维护状态**: `APPROVED`  
> **适用项目**: `flowEngine` (High-Throughput Workflow Engine)  
> **基准版本**: 2026-11-21  

---

## 1. 知识库目的与使用原则

本目录存储 `flowEngine` 长期有效的架构知识、核心业务规则、状态机模型、事务边界、并发控制策略以及各核心模块的内部规范。

专门为 AI Agent（特别是依托 `.agents/skills/git-code-review` 技能执行代码审查、MR/PR Review、架构审计与故障排查的智能体）提供结构化、权威的背景信息输入。

### 核心使用原则
1. **解释设计意图而非替代代码审查**: 本目录知识阐释系统设计不变量与合规边界，不能代替对 Git Diff 实际改动的证据化分析。
2. **按需精准加载 (Selective Loading)**: AI Agent 审查代码时，应首先读取本索引文件，并根据变更涉及的代码路径，按需加载对应的项目级和模块级知识，避免上下文污染。
3. **正式规则效力 (`APPROVED`)**: 本目录下标记为 `APPROVED` 的知识文件具备正式业务与技术约束效力。

---

## 2. 知识库清单全景

### 2.1 项目级长期知识 (`project-knowledge/`)

| 文件名 | 状态 | 适用维度 | 核心内容概述 |
|---|---|---|---|
| [`project-overview.md`](project-knowledge/project-overview.md) | `APPROVED` | 全项目 | 项目定位、六大架构支柱、技术栈选型、关键配置与性能权衡边界 |
| [`architecture.md`](project-knowledge/architecture.md) | `APPROVED` | 架构评审 | 11 步流水线分层模型、各层职责红线（做什么/严禁做什么）、依赖隔离与调用链约束 |
| [`module-responsibilities.md`](project-knowledge/module-responsibilities.md) | `APPROVED` | 架构/模块 | 模块目录清单、调用矩阵、严禁的跨模块耦合反模式、节点/网关扩展契约 |
| [`business-rules.md`](project-knowledge/business-rules.md) | `APPROVED` | 业务逻辑 | 7 类标准审批操作语义、会签/或签/比例签判定规则、加签终态门控、操作人权限约束 |
| [`state-machines.md`](project-knowledge/state-machines.md) | `APPROVED` | 流程流转 | 四层状态机模型（实例/节点/任务/Token）、编码表、合法/非法迁移矩阵、完成判定不变量 |
| [`transaction-constraints.md`](project-knowledge/transaction-constraints.md) | `APPROVED` | 数据/性能 | WAL 确认 ACK 边界、WriteBuffer 批量写与无外键设计、Outbox 模式、乐观锁冲突收敛 |
| [`concurrency-constraints.md`](project-knowledge/concurrency-constraints.md) | `APPROVED` | 并发/性能 | 三层并发模型、4096 虚拟分片单写者串行机制、多节点集群归属计算与心跳租约 |

### 2.2 模块专属上下文 (`module-context/`)

| 文件名 | 状态 | 关联模块包名 | 核心内容概述 |
|---|---|---|---|
| [`definition-compiler.md`](module-context/definition-compiler.md) | `APPROVED` | `definition` | JSON DSL 编译流水线（规范化/语义检查/图优化）、部署期 Fail-fast 校验硬约束 |
| [`instance.md`](module-context/instance.md) | `APPROVED` | `instance` | 流程实例生命周期、`startDirect` 绕过 Worker 排队优化边界、读己之写多级合并查询 |
| [`runtime-kernel.md`](module-context/runtime-kernel.md) | `APPROVED` | `runtime/kernel` | 调度内核双层分工、5 类 KernelSignal、Fork/Join 动态计数防死锁、链深与自环防护 |
| [`approval.md`](module-context/approval.md) | `APPROVED` | `runtime/node`, `runtime/planner` | 首次激活自动建任务、`NodeState.copy()` 副本推演、加签转办关系表、3-bit 状态位图 |
| [`route-gateway.md`](module-context/route-gateway.md) | `APPROVED` | `runtime/route` | 排他/并行/包容/汇聚网关流向策略、`joinCounted` 标记作用、纯函数式无状态契约 |
| [`sub-process.md`](module-context/sub-process.md) | `APPROVED` | `runtime/subprocess` | 内联 Scope 与独立子流程实例模式、最大嵌套深度 8 级门禁、跨实例恢复竞态退避重试 |
| [`persistence-wal.md`](module-context/persistence-wal.md) | `APPROVED` | `wal`, `writebuffer`, `recovery` | WAL 组提交、WriteBuffer 跨分片大批次落库与二分故障隔离、启动期 Checkpoint 幂等重放 |
| [`api-security.md`](module-context/api-security.md) | `APPROVED` | `api`, `infra/idempotent`, `identity` | REST 端点契约、`IdempotencyGuard` 载荷签名防护、操作人鉴权、统一错误码规范 |

---

## 3. 代码变更路径与上下文加载映射表 (Review Navigation Mapping)

AI Agent 在审查代码时，根据 Git Diff 中变更的源码路径，对照下表加载对应的上下文文件：

| 变更源码路径前缀 | 推荐加载的项目级知识 | 推荐加载的模块级知识 | 审查重点关注的风险维度 |
|---|---|---|---|
| `src/main/java/com/workflow/api/**` | `architecture.md`, `business-rules.md` | `api-security.md` | DTO 校验完整性、幂等键保护、越权风险、是否违规直连 Mapper |
| `src/main/java/com/workflow/definition/**` | `architecture.md` | `definition-compiler.md` | 编译期校验是否漏网、环路与自环防护、产出制品是否满足绝对不可变 |
| `src/main/java/com/workflow/instance/**` | `architecture.md`, `transaction-constraints.md` | `instance.md`, `runtime-kernel.md` | 启动流程是否绕过 WAL、强一致查询是否叠加在途索引、权限检查是否遗漏 |
| `src/main/java/com/workflow/resolver/**` | `architecture.md`, `concurrency-constraints.md` | `api-security.md` | 任务路由反查正确性、分片 Hash 计算是否一致、集群跨节点路由异常处理 |
| `src/main/java/com/workflow/runtime/worker/**` | `concurrency-constraints.md`, `architecture.md` | `runtime-kernel.md` | 分片单写者 CAS 调度是否被破坏、队列满背压处理、是否引入线程阻塞调用 |
| `src/main/java/com/workflow/runtime/kernel/**` | `state-machines.md`, `concurrency-constraints.md` | `runtime-kernel.md`, `route-gateway.md` | Token 树推进逻辑、动态 Join 计数与死锁、链深递减、是否违规引入数据库访问 |
| `src/main/java/com/workflow/runtime/node/Approval*` | `business-rules.md`, `state-machines.md` | `approval.md` | 签核策略逻辑、加签未决门控是否生效、是否直接修改原始 NodeState |
| `src/main/java/com/workflow/runtime/node/Gateway*` | `business-rules.md`, `state-machines.md` | `route-gateway.md`, `runtime-kernel.md` | 网关分支条件评估、`joinCounted` 标记、未命中分支回退处理 |
| `src/main/java/com/workflow/runtime/node/SubProcess*` | `business-rules.md`, `state-machines.md` | `sub-process.md` | 父子流程关系绑定、深度超限防护、完成回调通知与恢复重试 |
| `src/main/java/com/workflow/runtime/route/**` | `architecture.md` | `route-gateway.md` | 策略类是否保持无状态纯函数、分支判定确定性、特殊条件分支解析 |
| `src/main/java/com/workflow/runtime/planner/**` | `business-rules.md` | `approval.md` | 会签/或签/比例签数学判定边界、除零保护、加签任务状态感知 |
| `src/main/java/com/workflow/wal/**` | `transaction-constraints.md` | `persistence-wal.md` | LSN 递增保证、Group Commit 批刷完整性、磁盘满与异常容错 |
| `src/main/java/com/workflow/writebuffer/**` | `transaction-constraints.md` | `persistence-wal.md` | 批量 SQL 执行次序（防死锁）、二分故障隔离、乐观锁冲突收敛机制 |
| `src/main/java/com/workflow/recovery/**` | `transaction-constraints.md`, `state-machines.md`| `persistence-wal.md`, `runtime-kernel.md` | Checkpoint 读取准确性、WAL 补写回放幂等性、是否错误重发业务事件 |
| `src/main/java/com/workflow/event/**` | `transaction-constraints.md` | `persistence-wal.md` | Outbox 扫描租约与 Skip Locked、消费幂等防重、是否在核心链路同步发事件 |
| `src/main/resources/db/migration/**` | `transaction-constraints.md` | `persistence-wal.md` | DDL 兼容性（MariaDB/MySQL）、严禁添加外键约束、索引与高频查询匹配度 |

---

## 4. 冲突解决准则 (Conflict Resolution)

当代码变更（Git Diff）、提交说明（Commit Message / MR Context）与本目录知识产生冲突时，按以下优先级裁决：

1. **不可退让的系统底线（最高优先级）**:
   - 零数据丢失保证（WAL 先行与原子 ChangeSet）；
   - 单写者分片 FIFO 保证；
   - 编译制品不可变性；
   - 核心链路零数据库事务与零 I/O 阻塞。
   任何业务需求均**不得违背**上述底线，若有冲突，必须直接阻断（`BLOCK`）。
2. **明确批准的业务变更**:
   - 若 MR 携带明确的业务变更说明（例如经架构评审调整会签判定条件或加签流转位置），经审批后可修订相关业务规则文档。
3. **模糊与未确认冲突**:
   - 若代码行为与已有业务规则相悖且缺乏说明，必须判定为 `NEEDS_HUMAN_REVIEW` 或 `REQUEST_CHANGES`，严禁 AI 假定业务正确性。
