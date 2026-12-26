# 统一测试计划与用例编号矩阵（Unified Test Plan · 随需求演进）

> **定位（随需求演进层）**：本文件是 flowEngine 全部功能测试、接口测试、复合叠加测试与性能测试的**唯一用例编号矩阵与执行基线**。
> - 测试目录总入口与**需求迭代 5 步联动契约**：[`README.md`](README.md)
> - **固定约定层**（L1–L4 分层、有效组合原则、请求头/幂等、17 项标准错误码、五项不变量与模板）：[`extending-tests.md`](extending-tests.md)
> - **复杂功能叠加规范库（`C-01` ~ `C-21`，持续追加）**与 L1–L4 资产地图：[`comprehensive-test-playbook.md`](comprehensive-test-playbook.md)
>
> 版本：v2.1（2026-12-24，随需求迭代持续演进）
> 适用范围：全部 API、节点运行时、嵌套网关、签核策略、可逆撤回、退回直送、动态指派、子流程同步/异步、运行图预览、批量审批、总览精确统计、安全 FEEL、Disruptor 4.0 分片调度、委托规则、个人工作台/分层表单/版本升级、崩溃恢复与性能压测

---

## 一、测试目标与四层测试金字塔

### 1.1 核心原则

1. **禁止只写孤立单测**：凡涉及节点、任务、动作、网关、子流程、表达式、队列或持久化表的改造，除本功能用例外，必须补充**多特性叠加的复合场景**（`M` 组）。
2. **Recovery-First**：任何运行时状态变更必须验证「写完 WAL、未刷 DB 时宕机重启」后仍能从 **DB 基线 + 未落库 WAL 覆盖层** 正确恢复。
3. **参与对象完整性**：除开始/结束节点外，核心用例参与节点原则上至少包含 2 个处理人、2 条网关分支或 2 个子流程实例。
4. **前后端契约一致**：涉及路由、变量、动态指派、退回直送、子流程同步/异步时，同步验证 `/graph-preview` 与 `/action-context` 返回契约。
5. **诚实汇报**：需要外部服务（MySQL/Redis/运行中 Spring Boot）的用例未执行时必须在结论中如实标注，绝不虚报。

### 1.2 测试依据（代码位置）

| 领域 | 位置 |
|---|---|
| REST API 接口 | `src/main/java/com/workflow/api/controller/`（Approval、ProcessDefinition、WorkflowInstance、TaskQuery、Overview、MyWorkspace、Form、Delegation、AuditLog、Cluster、ActivationIntentAdmin） |
| 命令入口与并发调度 | `runtime/worker/SerialShardExecutor.java`（LMAX Disruptor `4.0.0` RingBuffer + 每分片单写者 CAS）、`resolver/DefaultCommandResolver.java`、`runtime/kernel/KernelCommandSubmitter.java` |
| 内核与 Token 树 | `runtime/kernel/DefaultWorkflowKernel.java`、`ExecutionToken.java` |
| 签核策略与安全表达式 | `runtime/planner/strategy/`（`COUNTERSIGN`/`OR_SIGN`/`PERCENTAGE`）、`ExpressionParser.java`（安全 FEEL 子集、`BigDecimal` 精度、白名单函数） |
| 节点运行时 | `runtime/node/`（`Approval`/`Gateway`/`SubProcess`/`MultiInstance`/`Automatic`/`Start`/`End`） |
| 任务级可逆撤回 | `runtime/recall/RecallService.java`（`SELF_ONLY` / `ALL_NODE_TASKS`、未收敛 Join 到达撤回、跨子流程、终态复活） |
| 退回与动态指派 | `runtime/node/ApprovalNodeExecutor.java`、`StartNodeExecutor.java`、动态指派规则持久化与路由优先级 |
| 子流程同步/异步协调 | `runtime/subprocess/SubProcessCoordinator.java`（`ALL`/`ANY`/`M_OF_N`、`cancelRemainingOnComplete`、`waitForCompletion`） |
| 运行图、批量审批与总览统计 | `runtime/query/InstanceGraphPreviewService.java`、`resolver/BatchTaskApprovalService.java`、`api/controller/OverviewController.java`（Flyway V31 租户联合索引 + Caffeine 异步刷新缓存） |
| 委托规则 | `delegation/`（单跳委托、双方均可/独占配置、有效期/动作作用域、禁链式/自代理/跨租户）、`DelegationController.java`、`DelegationRuleMapper.java` |
| 流程定义 DSL | `definition/compiler/ast/DefinitionAst.java`、`JsonDefinitionCompiler.java` |
| 错误码与幂等 | `api/controller/WorkflowExceptionHandler.java`、`infra/idempotent/IdempotencyGuard.java` |
| WAL / 异步落库 / 恢复 | `wal/`、`writebuffer/`、`recovery/RecoveryOrchestrator.java` |

### 1.3 四层测试金字塔

| 层级 | 运行环境 | 执行命令 | 职责定位 |
|---|---|---|---|
| **L1 单元与组件** | JVM 内存替身（离线、秒级） | `mvn -o test` | 策略、编译、FEEL、Disruptor 4.0、Kernel、WAL、WriteBuffer、幂等、委托、DynamicSQL、RecoveryOrchestrator 模拟重启 |
| **L2 进程内全 HTTP 复合回归** | MockMvc + 真实 Controller/Kernel/WAL/WriteBuffer 管线（离线、秒级） | `mvn -o test -Dtest=ComprehensiveApiEndToEndTest` | 无需外部 DB/Redis 即可在每次 CI 运行 `M`/`R`/`D`/`F`/`G`/`Q` 复合 HTTP 回归 |
| **L3 真实 HTTP 端到端套件** | 已启动 Spring Boot 服务 + MariaDB + Redis | `python3 scripts/run_suite.py --base-url http://127.0.0.1:8080`；兼容脚本 `scripts/api_functional_test.py`；Java 门控 `WORKFLOW_RUN_E2E_SUITE=true mvn -Dtest=ComprehensiveFlowSuiteTest test` | 插件化、可并行（`--workers N`）、自动缓存定义的端到端业务与复合验收；输出 JSON/Markdown 报告 |
| **L4 性能与故障恢复压测** | 真实 HTTP + 真实 MariaDB/Redis / 隔离基准 | `python3 scripts/unified_pressure_test.py`、`sustained_pressure_test.py`、`perf/`、`RealMySqlWalBenchmarkTest` | 吞吐、P50/P95/P99、长稳、强一致刷盘与真实宕机恢复基准 |

---

## 二、测试环境与通用不变量约定

### 2.1 环境与请求头约定

- 应用：Spring Boot `4.2.1`、Jackson 3（`tools.jackson.*`）、MyBatis `4.1.0`、LMAX Disruptor `4.0.0`、目标字节码 `release 21`（本地运行 JDK `27.0.1.1`）。
- 请求头约定：
  - `X-Operator-Id`：操作人身份（任务级撤回 `POST /tasks/{id}/recall` **强制要求非 0** 操作人，且请求体字段为 `reason` 而非 `opinion`）。
  - `X-Tenant-Id`：可选多租户上下文头（`scripts/run_suite.py --tenant-id` 已预留支持）。
- 唯一性约定：每次 `instances/start` 必须携带唯一 `businessKey`（或唯一变量），防止服务端 2 秒请求指纹防抖（`WF-1053`）；每次动作命令携带唯一 `commandId`（幂等验证除外）。

### 2.2 参与对象与命名约定

- 定义命名：Python 套件按模板逻辑名在单次运行内加锁缓存部署（`suite-<template>-<runId>`），避免并发重复部署；Java 门控套件使用 `suite-<场景ID>-<uuid>`。
- 预留测试数据不主动清库；需要清库的隔离基准统一在 [`../../perf/`](../../perf/README.md) 中执行。

### 2.3 五要素准出标准（Definition of Done）

任一功能或复合改造合入前，必须同时满足以下 5 项核验：

1. **正/逆序与边界**：并行/嵌套分支至少覆盖正序与逆序到达、同批并发、重复/冲突提交、空/缺失/非法输入快速失败。
2. **终态与无残留不变量**：终态实例无残留 `ACTIVE`/`WAITING` Token、无僵尸 `PENDING` 任务（异步不阻塞子流程除外，须单独校验父子关系收敛）。
3. **复合叠加覆盖**：至少包含 1 个 `M` 组 3+ 特性叠加场景，明确优先级、作废范围与审计事实来源。
4. **模拟重启恢复**：通过 `RecoveryOrchestrator` 从 **DB 基线 + 未落库 WAL 覆盖层** 重建新内核后，推进结果与未宕机一致且不重复合并/不丢配额/不死锁。
5. **契约与运行图一致**：`/graph-preview`（5 态 + `UNKNOWN`/`CONDITION_EVAL`/`GATEWAY_DESIGNATION`/`DIRECT_RETURN`）与 `/action-context` 返回与运行时实际路由一致；前端 JS 变更通过 `node --check`。

---

## 三、复合特性交互排查矩阵

新增或修改左侧特性时，设计用例必须连带覆盖右侧叠加项：

| 改动领域 | 必查叠加场景（对应测试组） |
|---|---|
| 网关 / Join / Fork | 多层嵌套 Fork-Join、先内后外 vs 先外后内、单分支内层 Join 直通、未收敛 Join 撤回、异步子流程穿过 Join、`DROP_TERMINATED`（`F` / `R` / `M`） |
| 审批策略（或签/会签/比例签） | 加签/转办/委托叠加、`DIRECT_RETURN`/`SEQUENTIAL`/退回 `START` + `RESUBMIT`、跳审、撤回 `SELF_ONLY`/`ALL_NODE_TASKS`、超时自动通过/驳回、批量审批与或签 `WF-3203`（`A` / `D` / `R` / `G` / `M`） |
| 子流程（内联 / 独立实例） | `waitForCompletion` 同步 vs 异步、`ALL`/`ANY`/`M_OF_N` 与 `cancelRemainingOnComplete`、父先终态后异步子回调收敛、跨子流程撤回与终态复活（`S` / `F` / `R` / `M`） |
| 动态指派 / 退回直送 | 审批人指派 + 网关分支指派（高于 FEEL）、多次指派以最新为准、退回重走覆盖、`/graph-preview` 一致性（`D` / `G` / `M`） |
| 表达式 / 组织 / 委托 / 多租户 | FEEL 编译期安全拒绝、`BigDecimal` 精度、缺失路径判 `null`、`X-Tenant-Id` 边界隔离、单跳委托与 `tenant_id` SQL 约束（`Q` / `Z`） |

---

## 四、统一测试用例矩阵

> 编号规则：保留既有 `U / I / A / B / C / S / X / E / T / P` 编号不漂移；新增 `R / D / F / G / Q / M / Z` 组覆盖新特性与复合叠加。详细扩展模板见 [`extending-tests.md`](extending-tests.md)。

### U 组：流程定义管理（deploy / list / getById / delete）

| ID | 场景 | 依据 | 预期 | 校验 | 层级 |
|---|---|---|---|---|---|
| U-01 | 部署完整多节点定义（含全部节点类型） | `JsonDefinitionCompiler` | `success=true`，返回 `id`/`version` | 定义表与 GET 详情一致 | L2/L3 |
| U-02 | 部署非法 JSON | `JsonDefinitionCompiler` | `success=false`，`WF-3001` | 无新增行 | L2/L3 |
| U-03 | 部署自环无 `loopGuard` | `SemanticCheckStage.rejectCycles` | `success=false`，`WF-3001` | 无新增行 | L2/L3 |
| U-04 | 同 `keyName` 重复部署 | `ProcessDefinitionService.normalizeIdentity` | `success=true`，`version+1` | 两版本并存可查 | L2/L3 |
| U-05 | 删除定义/删除不存在 | `ProcessDefinitionController` | 存在 `success=true`；不存在 `WF-1404` | 删除后 GET 返回 `WF-1404` | L2/L3 |

### I 组：实例生命周期与查询（start / detail / status / current-nodes / records / tasks）

| ID | 场景 | 依据 | 预期 | 校验 | 层级 |
|---|---|---|---|---|---|
| I-01 | 启动实例进入首审批节点 | `StartNodeExecutor` | 返回 `instanceId` | `RUNNING`；首节点 2 个待办 | L2/L3 |
| I-02 | 查询详情/状态/当前节点/记录 | `InstanceQueryService` | 全部 `success=true` | 节点与流转记录一致 | L2/L3 |
| I-03 | 无效参数启动 | `StartWorkflowHttpRequest` | `WF-1001` | 无实例创建 | L2/L3 |
| I-04 | 用不存在定义启动 | `WorkflowInstanceService` | `WF-1404` | 无实例创建 | L2/L3 |
| I-05 | 按定义查实例列表 | `WorkflowInstanceController` | 列表含新建实例 | ID 匹配 | L2/L3 |
| I-06 | 任务列表查询与过滤 | `TaskQueryController` | 按实例/处理人/状态过滤准确 | 与任务表一致 | L2/L3 |

### A 组：审批命令与签核策略（approve / reject / transfer / add-sign）

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| A-01 | 会签三人全部通过 | 前两次 `RUNNING`，第三次 `COMPLETED`，audit=3 | L3 |
| A-02 | 会签部分通过+一人驳回 | 驳回即 `REJECTED`，其余任务 `VOIDED` | L3 |
| A-03 | 或签一人通过即完成 | 单票 `APPROVED`，其余任务 `VOIDED` | L3 |
| A-04 | 或签全部驳回才驳回 | 全驳回后 `REJECTED` | L3 |
| A-05 | 比例签 2/3 达阈值 | 第 2 票达到 `0.67` 完成，第 3 票作废 | L3 |
| A-06 | 比例签挂起后补齐 | `threshold=0.5` 第 1 票挂起，第 2 票通过 | L3 |
| A-07 | 比例签全完成未达阈值驳回 | 1/3 < 0.67 → `REJECTED` | L3 |
| A-08 | 转办 | 源任务 `TRANSFERRED`，新任务归属目标人 | L3 |
| A-09 | 加签 AFTER | 等待含加签在内全部通过 | L3 |
| A-10 | 加签 BEFORE + 会签门控 | 未完成加签前单票驳回不提前终态 | L3 |
| A-11 | 终态节点重复审批 | `WF-3203` | L3 |
| A-12 | 终态实例命令 | `WF-3202` | L3 |
| A-13 | 幂等重放同 `commandId` | 返回缓存成功，audit 不重复 | L3 |
| A-14 | 同 `commandId` 不同载荷 | `WF-1051` | L3 |
| A-15 | 多活动节点未指定 `nodeId` | `WF-3101` | L3 |
| A-16 | 无效任务 ID | `WF-1001` 或 `WF-1404` | L2/L3 |
| A-17 | 审批携带变量 | 变量落库并供下游网关求值 | L3 |
| A-18 | 缺 `commandId` 参数校验 | `WF-1001` | L2/L3 |
| A-19 | 转办后新任务审批完成流程 | 实例 `COMPLETED` | L3 |
| A-20 | 转办后源任务不再驱动节点 | 实例保持 `RUNNING` | L3 |
| A-21 | 加签任务驳回终止节点 | 节点 `REJECTED` | L3 |
| A-22 | 加签任务再转办组合 | 全通过后 `COMPLETED` | L3 |
| A-23 | 加签到任意目标用户 | 新任务落库 | L3 |
| A-24 | 转办到任意目标用户 | 新任务落库 | L3 |
| A-25 | 驳回后再审核同一任务 | `WF-3202` | L3 |
| A-26 | 前加签门控完整闭环 | 原 2 人+加签均通过后完成 | L3 |

### B 组：网关与基础分支（EXCLUSIVE / INCLUSIVE / PARALLEL / JOIN）

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| B-01 | 排他网关命中单分支（含 FEEL 复合条件） | 仅进入命中分支 | L1/L2/L3 |
| B-02 | 排他网关无分支命中挂起 | Token 挂起、无报错 | L3 |
| B-03 | 包容网关多条件命中 Fork | 多分支同时激活 | L3 |
| B-04 | 包容网关单条件命中退化 | 仅进入命中分支（不 Fork） | L3 |
| B-05 | 并行网关 Fork 两分支 | 两分支同时激活 | L3 |
| B-06 | 并行网关 Join 汇聚完成 | 两分支均完成后 `COMPLETED` | L3 |
| B-07 | 审批变量触发挂起网关重评估 | 变量补充后从挂起恢复流转 | L3 |

### C 组：回签 / 跳转 / 实例撤回 / 自连

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| C-01 | 回签到前置审批节点 | 目标节点重新激活 | L3 |
| C-02 | 跳转到指定节点 | 源任务 `VOIDED`，直接进入目标 | L3 |
| C-03 | 撤回实例（`withdraw`） | 实例 `CANCELED`，待办作废，后续 `WF-3202` | L3 |
| C-04 | 自连审批（条件路由回自身 + `loopGuard`） | 按轮次递增完成且不误报循环超限 | L3 |
| C-05 | 回签到并行分支的 Join 汇聚 | 重走后正常汇聚不死锁 | L3 |
| C-06 | 撤回后查询状态 | `CANCELED` | L3 |
| C-07 | 跳转到不存在的节点 | 拒绝且无状态变化 | L3 |
| C-08 | 退回到不存在的节点 | 拒绝且无状态变化 | L3 |
| C-09 | 撤回幂等重放 | 返回缓存成功 | L3 |
| C-10 | 撤回后转办/驳回均被拒 | `WF-3202` | L3 |

### S 组：基础子流程与多实例

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| S-01 | 子流程完整执行回父 | 父子依次完成 | L3 |
| S-02 | 多实例 2 目标并行 | 并行激活并汇聚回父 | L3 |
| S-03 | 嵌套子流程 | 三层逐层完成回父 | L3 |
| S-04 | 多实例 × 会签 | 各目标会签完成后汇聚 | L3 |
| S-05 | 子流程 × 并行 | 子流程分支与审批分支并行汇聚 | L3 |

### X 组：基础组合场景

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| X-01 | 并行 × 会签 | 两分支独立会签后汇聚 | L3 |
| X-02 | 并行 × 或签 | 每分支单票后汇聚 | L3 |
| X-03 | 回签 × 并行 | 回签后整段并行重新 Fork | L3 |
| X-04 | 排他分支内嵌子流程 | 仅命中分支执行子流程 | L3 |
| X-05 | 包容多分支各自会签后 Join | 双命中会签后汇聚 | L3 |
| X-06 | 长链路混合 | 会签→排他→并行→回签→子流程→END | L3 |

### E 组：异常处理与一致性

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| E-01 | 同一任务并发双审批 | 恰好一次生效，另一返回 `WF-3203`/冲突收敛 | L3 |
| E-02 | 同实例命令 FIFO 顺序 | `SerialShardExecutor` 保序、版本连续 | L1/L3 |
| E-03 | 幂等启动重放 | 不创建第二个实例 | L3 |
| E-04 | 死信隔离与瞬时失败重试 | 由 `WriteBufferTest` / `MySqlGroupCommitterTest` 覆盖 | L1 |
| E-05 | WAL 尾部损坏与恢复 | 由 `FileWalRepositoryTest` / `RecoveryOrchestratorTest` 覆盖 | L1 |
| E-06 | 背压与系统繁忙 | 由 `SerialShardExecutorTest` / `IdempotencyGuardTest` 覆盖 | L1 |

### T 组：节点超时与自动节点

| ID | 场景 | 预期 | 层级 |
|---|---|---|---|
| T-01 | 节点超时自动审批（`AUTO_APPROVE`） | 超时后自动通过并推进流程 | L1/L3 |
| T-02 | 节点超时自动驳回（`AUTO_REJECT`） | 超时后节点驳回 | L1/L3 |
| T-03 | 节点超时仅通知（`NOTIFY`） | 任务保持待办并产生通知事件 | L1/L3 |
| T-04 | 自动节点 fail-closed | 未注册处理器时启动拒绝 | L3 |

### R 组（新增）：任务/动作级可逆撤回（`POST /tasks/{id}/recall`）

| ID | 场景 | 依据 | 预期与校验 | 层级 |
|---|---|---|---|---|
| R-01 | 同节点未流转时任务撤回 | `RecallService` | 仅撤回操作人本人任务，不影响同伴已审状态 | L1/L3 |
| R-02 | 跨节点撤回策略（`SELF_ONLY` vs `ALL_NODE_TASKS`） | `RecallService` / `ExecutionGraphNode` | `SELF_ONLY` 仅恢复本人任务；`ALL_NODE_TASKS` 恢复节点全部任务并作废下游未操作任务 | L1/L2/L3 |
| R-03 | 未收敛 Join 到达撤回与收敛后拒绝 | `RecallService` / `DefaultWorkflowKernel` | 汇聚未放行时允许撤回并撤销到达记录；汇聚放行后撤回返回 `409 / WF-3204` | L1/L2/L3 |
| R-04 | 跨子流程可逆撤回 | `RecallService` / `SubProcessCoordinator` | 上游撤回自动取消未操作子流程；子流程末节点撤回可恢复父/子对应节点 | L1/L3 |
| R-05 | 终态实例复活与退回任务撤回边界 | `RecallService` | `allowRecallAfterComplete=true` 时完成节点可撤回并复活为 `RUNNING`；身份缺失/越权拒绝（`WF-3204` / `WF-3403`） | L1/L2/L3 |

### D 组（新增）：退回前置节点与动态指派

| ID | 场景 | 依据 | 预期与校验 | 层级 |
|---|---|---|---|---|
| D-01 | 退回直达（`DIRECT_RETURN`） | `ApprovalNodeExecutor` | `A→B→C` 从 `C` 退 `A`，`A` 通过后直达 `C`，跳过 `B` | L1/L2/L3 |
| D-02 | 退回顺序重走（`SEQUENTIAL`） | `ApprovalNodeExecutor` | `A→B→C` 从 `C` 退 `A`，`A` 通过后顺序经 `B` 再到 `C` | L1/L2/L3 |
| D-03 | 退回 `START` + 发起人 `RESUBMIT` | `StartNodeExecutor` | 生成发起人待办；`resubmit` 后按退回模式流转（直达目标或顺序执行），不与 `businessKey` 冲突 | L1/L2/L3 |
| D-04 | 审批人动态指派与多次覆盖 | `DynamicDesignation` | 前置节点指定后续审批人；退回重走再次指派时以最新结果为准 | L1/L2/L3 |
| D-05 | 网关分支动态指派覆盖 FEEL 条件 | `GatewayNodeExecutor` / `InstanceGraphPreviewService` | 即使变量满足 FEEL 条件，显式 `GATEWAY_BRANCH` 指派优先命中目标分支；`/graph-preview` 同步反映 | L1/L2/L3 |

### F 组（新增）：嵌套 Fork-Join 与多子流程同步/异步

| ID | 场景 | 依据 | 预期与校验 | 层级 |
|---|---|---|---|---|
| F-01 | 4 路嵌套 Parallel + Inclusive Join | `NestedForkJoinKernelTest` | 先内后外 / 先外后内两种到达顺序均无提前激活、无死锁、无残留 Token | L1/L2 |
| F-02 | 3 层嵌套 Fork-Join 全 HTTP 推进 | `DefaultWorkflowKernel` | 各层锚点正确回挂与终态化，最终 `COMPLETED` | L2/L3 |
| F-03 | 单分支内层 Join 拓扑直通 | `isStrictSingleBranchInnerJoin` | 内层单分支 Join 不阻塞外层 Parallel 汇聚 | L1/L2/L3 |
| F-04 | 同步多子流程 `ANY` 自动取消兄弟 | `SubProcessCoordinator` | 任一子流程完成后父流程放行，其余未完成兄弟子流程自动取消 | L1/L2/L3 |
| F-05 | 异步不阻塞子流程（`waitForCompletion=false`） | `SubProcessNodeExecutor` / `SubProcessCoordinator` | 父节点发起子流程后立即放行；父先终态后异步子流程仍能正常完成并收敛关系终态 | L1/L2/L3 |
| F-06 | `M_OF_N` 与 `cancelRemainingOnComplete=false` | `SubProcessCoordinator` | 达阈值放行且保留未完成子流程继续独立运行 | L1/L3 |

### G 组（新增）：运行图预览、批量审批、总览统计与友好交互

| ID | 场景 | 依据 | 预期与校验 | 层级 |
|---|---|---|---|---|
| G-01 | `/graph-preview` 5 态与路由预测 | `InstanceGraphPreviewService` | 准确区分 `COMPLETED`/`ACTIVE`/`WAITING`/`PREDICTED`/`UNSTARTED` 及 `UNKNOWN`/`CONDITION_EVAL`/`GATEWAY_DESIGNATION`/`DIRECT_RETURN` | L1/L2/L3 |
| G-02 | 批量同意/驳回与或签冲突显式上报 | `BatchTaskApprovalService` | 同实例串行、跨实例并行；同或签节点两条任务 1 成功 + 1 明确返回 `WF-3203`（不静默跳过） | L1/L2/L3 |
| G-03 | 按 `taskId` 精确搜索任务 | `TaskQueryController` | `GET /api/v1/tasks?taskId=<id>` 精确返回单条任务 | L2/L3 |
| G-04 | 资源不存在友好 404 | `WorkflowExceptionHandler` | 不存在的实例/运行图返回 HTTP `404 / WF-1404`，不输出 `WF-3301` 堆栈 | L2/L3 |
| G-05 | 总览精确统计 `/api/v1/overview/stats` 与跨实例批量审批 | `OverviewController` / `BatchTaskApprovalService` / V31 索引 | 全量口径（在途/完成/异常实例、待办/已完成任务）不受 200 条列表截断；缓存与索引保障毫秒级响应；跨实例批量审批正确透传 `X-Tenant-Id` | L2/L3 |

### Q 组（新增）：内核升级、安全表达式、委托与崩溃恢复

| ID | 场景 | 依据 | 预期与校验 | 层级 |
|---|---|---|---|---|
| Q-01 | 安全 FEEL 子集、`BigDecimal` 精度与脚本拒绝 | `ExpressionParserTest` | 支持 `and/or/not/in`/列表/白名单函数/括号优先级/缺失路径 `null`；拒绝反射与任意方法调用 | L1/L2/L3 |
| Q-02 | Disruptor 4.0 分片调度、背压与 JDK 27 零告警 | `SerialShardExecutorTest` | 同分片严格串行、跨分片并行、满载非阻塞拒绝、优雅停机 | L1 |
| Q-03 | 单跳委托规则与 SQL 租户/语法安全 | `DelegationResolverTest` / `MyBatisDelegationRuleRepositoryTest` / `DelegationControllerTest` / `DynamicSqlSyntaxTest` | 有效期/流程/动作范围生效；禁链式/自代理/跨租户；`PendingTaskFeed` 与无 `ruleId` 审计按实例租户隔离；Mapper 显式 `@Mapper`、`batchUpdateDelegationPeerTaskIds` 通过 `process_instance` 子查询约束租户且动态 SQL 无黏连 | L1 |
| Q-05 | 委托任务持久化与重启恢复 | `MyBatisNodeStateRepositoryTest` / `NodeStateHydrator` / `MyBatisStorageSink` / `WorkflowInstanceService` | `delegator_id`、`delegation_rule_id`、双向 `delegation_peer_task_id` 随同一 ChangeSet/WAL 批量落库；启动发布与节点水合均保持互斥配对且 `effectiveTaskCount()` 不膨胀（比例签 `0.66` 阈值精确判定） | L1/L2 |
| Q-04 | DB 基线 + 未落库 WAL 覆盖层模拟宕机恢复 | `RecoveryOrchestratorTest` | 半途嵌套 Fork-Join、未收敛 Join、异步子流程恢复后等待阈值与归属不丢失、不重复合并 | L1 |

### M 组（新增）：复合多特性叠加验收场景（3+ 特性同图）

| ID | 场景 | 叠加特性 | 预期与校验 | 层级 |
|---|---|---|---|---|
| M-01 | 复刻 `409951995227537408`（正序 & 逆序） | 并行 + 嵌套包容 + 3 路子流程 `ANY` 自动取消 + 双层 Join + 运行图 | 无论内层/子流程先完成还是外层先完成，`join_gateway0` 均不误放行也不滞留 `WAITING` | L2/L3 |
| M-02 | 并行分支 + 异步子流程 + 兄弟汇聚 + 运行图 | `PARALLEL` + `SUBPROCESS(waitForCompletion=false)` + `JOIN` + `/graph-preview` | 异步子流程启动后父分支直接推进并完成；父终态后子流程仍可独立完成且关系收敛 | L2/L3 |
| M-03 | FEEL + 动态指派覆盖 + 跨节点全员撤回 + 预测 | FEEL 复合条件 + `GATEWAY_BRANCH` 指派 + `ALL_NODE_TASKS` 撤回 + `/graph-preview` | 指派覆盖 FEEL；撤回恢复节点全员任务并作废下游；重审后仍按最新路由规则收敛 | L2/L3 |
| M-04 | 退回直达 + FEEL + 动态指派 + 退回后重走 | `DIRECT_RETURN` + `START/RESUBMIT` + 动态指派 + 运行图预测 | 退回直送跳过中间节点；退回重审重新指派以最新为准 | L2/L3 |
| M-05 | 会签/比例签 + 加签 + 批量审批 + 撤回 | `COUNTERSIGN`/`OR_SIGN` + 加签 + 批量并发 + 任务撤回 | 批量不乱序、冲突显式报 `WF-3203`、撤回边界正确 | L1/L3 |
| M-06 | 比例签 + 双发/独占委托 + 未刷盘查询 + 全员撤回 | `PERCENTAGE(0.66)` + 双发/独占运行时派发 + 独占在途自动转办 + `/tasks` 未刷盘叠加 + 跨节点 `ALL_NODE_TASKS` 撤回 | 3 逻辑槽位生成 4 条物理待办不膨胀分母；未刷盘窗口 `/tasks` 保留 `delegated` 元数据；`1/3` 不放行、`2/3` 放行；撤回恢复已审任务且不复活双发竞争失败对端 | L2 |
| M-07 | 双发委托 + 前加签（`BEFORE`/`HANDOFF_TO_ADDER`）+ 转交 + 防链式 + 最终决定（对应 `C-01`） | 双发委托 + 前加签门控 + `TRANSFER` + 防链式 `WF-3403` + 驳回回流最终决定 | 门控拦截 `WF-3203`；转交继承 `delegatorId` 且原任务作废；链式二跳返回 `WF-3403`；加签人驳回回流最终决定给发起人并闭环 `COMPLETED` | L3 |
| M-08 | 前加签 + 转交 + 动态指派覆盖 FEEL + 退回直送 + 运行图（对应 `C-16`） | `BEFORE` 加签 + `TRANSFER` + `GATEWAY_BRANCH`/`ASSIGNEE` 指派 + `DIRECT_RETURN` + `/graph-preview` | 前加签转交解除门控；指派覆盖 FEEL 激活目标分支；退回直送跳过网关回归目标节点直至 `COMPLETED` | L3 |

### Z 组（新增）：企业级演进扩展预留槽

| ID | 场景 | 状态 | 启用方式 |
|---|---|---|---|
| Z-01 | 多租户 `X-Tenant-Id` 读写与任务隔离 | 预留槽（待租户路由器批次落地后转正） | `WORKFLOW_TEST_MULTI_TENANT=true` + `--tenant-id` |
| Z-02 | 单跳委托（双方均可/独占配置）代办、待办合并、审计与原审批人/代理人双撤回 | 已开放（L1/L2/L3 均已覆盖） | `DelegationControllerTest` / `ComprehensiveApiEndToEndTest` / `run_suite.py --case Z-02` |
| Z-03 | 新建规则同步在途任务、运行时派发与宕机恢复 | 已开放（L1/L2/L3 均已覆盖） | 新建双方可办规则生成互斥配对任务；独占规则自动转办（原任务 `TRANSFERRED`）；规则/任务重复提交不重复派发；WAL + WriteBuffer 批量落库（实例租户子查询）后可重建配对关系 |
| Z-04 | 委托 + 撤回 + 独占/链式边界 | 已开放（L2/L3） | 代理人完成后撤回仅恢复实际操作者任务；原审批人访问独占代理任务被拒；已派发任务禁止 A→B→C 二跳；对端已 `VOIDED` 时 `includeDelegated=true` 仍可见有效原待办 |

### P 组：性能压测（基于统一用例）

| ID | 场景 | 脚本 | 参数/口径 | 层级 |
|---|---|---|---|---|
| P-01 | ASYNC 启动压测（基准档） | `unified_pressure_test.py --mode start` | 500 请求 / 32 并发 / keep-alive | L4 |
| P-02 | ASYNC 高并发档 | 同上 | 2000 请求 / 64 并发 | L4 |
| P-03 | 审批链混合压测 | `unified_pressure_test.py --mode approve` | 500 实例 / 32 并发审批 | L4 |
| P-04 | MYSQL 强一致压测 | `unified_pressure_test.py --mode strong-commit` | 200/500 请求 / 8/32 并发 | L4 |
| P-05 | ASYNC 启动 Worker 绕过 A/B | `WORKFLOW_ASYNC_START_BYPASS_WORKER` | 对比 `false`/`true` 吞吐与 P99 | L4 |
| P-06 | 多实例并发审批 | `unified_pressure_test.py --mode approve` | 32/64/128 并发 | L4 |
| P-07 | 启动后立即审批 | keep-alive 客户端 | 间隔 0/10/100/500ms | L4 |
| P-08 | 同实例连续审批与竞态 | `SerialShardExecutor` | 串行/乱序/并发竞态 | L2/L3/L4 |
| P-09 | Worker 并发度 A/B | `WORKFLOW_WORKER_COUNT=16/32/64` | 吞吐与 P99 权衡 | L4 |
| P-10 | L1 ExecutionToken 缓存维护基准 | `L1ExecutionTokenCacheTest` | 100000 次 put / 容量 50000 | L1 |

---

### W 组：用户端个人工作台、分层表单建模、审批字段权限与版本升级回填

| ID | 场景 | 依据 | 预期 | 校验 | 层级 |
|---|---|---|---|---|---|
| W-01 | 个人工作台 `/api/v1/my/**` 身份隔离与委托独立已读 | `MyWorkspaceController`、`TaskReadStateMapper` | 非法 `X-Operator-Id`（`<=0`）拒绝；代理人与原审批人已读状态彼此独立；抄送预留返回空列表 | `MyWorkspaceControllerTest` | L1 |
| W-02 | FEEL 算术/向量聚合与 `USED_ONLY` 路径裁剪 | `ExpressionParser`、`VariableUsageAnalyzer` | `sum(items.price * items.qty)` 精确求值；未引用字段与子表列不进入热层变量 | `VariableUsageAnalyzerTest` | L1 |
| W-03 | 分层表单 Schema 校验、不可变发布与孤儿 `STAGED` 回收 | `FormDefinitionService`、`FormDataService` | 子表 `<=20` 行、附件 URL/路径 `<=5MB`、计算字段服务端重算、发布后不可改、租约回收孤儿修订 | `FormModelingAndRevisionTest` | L1 |
| W-04 | 流程/节点表单绑定、`HIDDEN` 剥离、三方合并与退回开始重提 | `FormSubmissionCoordinator`、`StartNodeExecutor` | 部署校验重名与锁版、`HIDDEN` 服务端剥离、驳回默认跳过必填、会签不重叠合并/重叠 409、退回 `START` 可编辑重提 | `FormBindingAndApprovalTest` | L1 |
| W-05 | `v1 → v2` 在途版本升级、5 步回填与模拟宕机恢复 | `DefinitionVersionDiffService`、`DefinitionUpgradeService` | Dry-Run 预检、`job_key` 幂等、未收敛 Fork-Join 拒绝、5 步优先级回填、`FileWalRepository` + `RecoveryOrchestrator` 恢复 | `DefinitionUpgradeAndBackfillTest` | L1 |
| W-06 | 门户+委托+`USED_ONLY` 表单+撤回回滚+退回直送+批量必填隔离+升级恢复复合回归 | `PortalFormAndUpgradeCompositeTest` | 全链路无串扰、批量单条 `WF-1001` 隔离、WAL 恢复不丢版本绑定与待补录清单 | `PortalFormAndUpgradeCompositeTest` | L1/L2 |

---

## 五、执行指南与工具入口

```bash
# L1 + L2 离线全量回归（CI 默认门禁）
mvn -o test
mvn -o package -DskipTests

# L2 进程内全 HTTP 复合回归（秒级）
mvn -o test -Dtest=ComprehensiveApiEndToEndTest

# L3 插件化真实 HTTP 套件（需已启动 http://127.0.0.1:8080）
python3 scripts/run_suite.py --list
python3 scripts/run_suite.py --group M --workers 4 --report-md perf/results/suite.md
python3 scripts/run_suite.py --tag recall --base-url http://127.0.0.1:8080
python3 scripts/run_suite.py --case M-01,R-03 --tenant-id t-demo

# L3 兼容全接口脚本 & L4 压测
python3 scripts/api_functional_test.py --base-url http://127.0.0.1:8080
python3 scripts/sustained_pressure_test.py --mode start --duration-s 60
```

> 历史脚本 `scripts/functional_cases.py` 原样保留以兼容旧调用；新用例统一扩展到 `scripts/test_suite/cases/`，详见 [`extending-tests.md`](extending-tests.md)。

---

## 六、执行结果基线

### 6.1 2026-12-24 基线验证（B1–B6 个人工作台、分层表单建模与版本升级回填）

- **L1 + L2 离线全量（JDK 27.0.1.1 / release 21）**：`mvn -o test` 通过（**641** 用例，0 failures，0 errors，87 个环境门控用例按预期跳过）；`mvn -o package -DskipTests` 构建成功。
- **前端 JS 语法自检**：`node --check` 全部通过（`identity.js`、`api.js`、`portal.js`、`forms.js`、`form-renderer.js`、`main.js`、`ui.js`、`graph.js`、`tasks.js`、`designer.js`、`definitions.js`）。
- **新增专项与复合回归**：`MyWorkspaceControllerTest`（4/4）、`VariableUsageAnalyzerTest`、`FormModelingAndRevisionTest`（3/3）、`FormBindingAndApprovalTest`（3/3）、`DefinitionUpgradeAndBackfillTest`（3/3，含 `FileWalRepository` + `RecoveryOrchestrator` 模拟宕机恢复）、`PortalFormAndUpgradeCompositeTest`（2/2）与 `DynamicSqlSyntaxTest`（含 `DefinitionUpgradeJobMapper`、`FormDataMapper.claimStaleStagedRevisions` 非 `<script>` 比较符防 `&lt;` 回归与 `WorkflowInstanceMapper.batchRebindDefinitions` 校验）全部通过。
- **未执行项说明**：本轮未启动本地 MariaDB 与 `http://localhost:8080` 服务，因此 L3 Python 真实 HTTP 端到端套件（`scripts/run_suite.py` / `scripts/api_functional_test.py`）与 L4 压测未在本次离线环境中运行。

### 6.2 2026-12-20 基线验证

- **L1 + L2 离线全量（JDK 27.0.1.1 / release 21）**：`mvn -o test` 通过（**611** 用例，0 failures，0 errors，87 个环境门控用例按预期跳过），**零 `sun.misc.Unsafe` 弃用告警**；`mvn -o package -DskipTests` 构建成功。
- **前端与脚本框架自检**：`node --check` 通过（`delegations.js`、`tasks.js`、`main.js`、`ui.js`）；`python3 -m py_compile` 通过；`python3 -m unittest discover -s scripts/test_suite/tests -v` 通过（**5/5**）；`scripts/run_suite.py --list` 自动发现 **26** 条用例（含 `Z-02`、`Z-03`）。
- **Disruptor 4.0 / FEEL / 委托 / 嵌套 Fork-Join / 动态 SQL 专项**：`SerialShardExecutorTest`（10/10）、`ExpressionParserTest`、`DelegationResolverTest`、`MyBatisDelegationRuleRepositoryTest`、`DelegationControllerTest`（含 `PendingTaskFeed` 与无 `ruleId` 审计租户隔离）、`DynamicSqlSyntaxTest`（含 `batchUpdateDelegationPeerTaskIds` 租户子查询与空白校验）、`MyBatisNodeStateRepositoryTest`（含 `NodeStateHydrator` 未刷盘配对恢复与 `PercentageSignStrategy(0.66)` 槽位不膨胀断言）均通过。
- **L2 `ComprehensiveApiEndToEndTest`（14/14）**：进程内全 HTTP 复合回归通过，覆盖 `M-01`/`M-02`/`M-03`/`M-06`、`F-02`~`F-05`、`D-01`~`D-05`、`R-02`/`R-03`/`R-05`、`G-01`~`G-04` 及 `Z-02`~`Z-04`。本次新增 `M-06` 同步发现并修复了 `WorkflowInstanceService.publishActiveNodeStates` 启动首节点未注册互斥委托配对的缺陷。
- **L4 离线微基准**：`L1ExecutionTokenCacheTest`（`100000` put / `50000` 容量：`995,389.69/s`，3/3 通过）、`SerialShardExecutorTest`（10/10 通过）、`ThroughputAcceptanceTest`（`worker-only` `10000`：`142,470.27/s`，1/1 通过）。
- **L3 真实 HTTP 实测（`http://127.0.0.1:8080`，`--tenant-id legacy`，workers=4）**：
  - 本次实测时本地 `8080` 仍在运行修复前旧字节码且采用默认 `WORKFLOW_ALLOWED_OPERATOR_IDS=0,88`，随后在 L4 阶段连接断开（未重启新 JAR）。
  - 结果：**total=26，pass=7，fail=18，skip=1**（`Z-01` 按开关跳过）。
  - 通过（7）：`Z-03`（双发配对防重 + 独占在途自动转办）、`G-01`、`G-02`、`G-03`、`G-04`、`R-01`、`U-01`。
  - 未通过分类（18，均需环境对齐或专项跟进）：
    - `Z-02`（1）：旧进程未加载本次 `TaskQueryController` 未刷盘覆盖层修复，刚启动任务仍返回 `delegated=false`（重启新 JAR 后复测）；
    - `WF-3403`（13：`A-01`/`A-03`/`B-01`/`D-01`~`D-03`/`F-02`/`F-03`/`M-01`/`M-03`/`R-02`/`R-03`/`R-05`）：本地运行服务 `allowed-operator-ids` 仅含 `0,88`，用例默认使用了非白名单操作人 ID；
    - `/sub-processes` 未刷盘窗口 `WF-1404`（3：`F-04`/`F-05`/`M-02`）：启动后立即请求 `/api/v1/instances/{id}/sub-processes` 时未回落 `PendingChangeStore`；
    - `D-05`（1）：`/graph-preview` 将待上游指派分支的 `gw1` 标为 `PREDICTED`（用例断言 `UNSTARTED`）。
- **L4 真实 HTTP 压测（未完成）**：`unified_pressure_test.py` 脚本当前未注入 `X-Tenant-Id` 请求头（返回 `400 WF-1001 X-Tenant-Id is required`）；紧随其后执行 `sustained_pressure_test.py` 时本地 `127.0.0.1:8080` 已关闭（`Connection refused`），真实 HTTP 压测指标待服务重启且脚本补齐租户头后重跑。

### 6.2 历史执行记录（2026-08-22 ~ 08-23，v1.2）

- **L1/L2**：201 个测试全部通过（0 失败、0 错误）。
- **L3 `ComprehensiveFlowSuiteTest`**：67 个基础场景（U:3 / I:4 / A:26 / B:7 / C:10 / S:5 / X:6 / E:2 / T:4）分批验证 67/67 通过，成功率 100%。
- **P-10**：L1 ExecutionToken 缓存 put 吞吐由 `395243.96/s` 提升至 `1.13～1.32M/s`，专项 3/3 通过。
- **历史问题归档**：P-1（`event_outbox` 索引 `idx_event_claim` 7s→8ms）、P-4~P-15（并行路由、Join 入边统计、L1 缓存一致性、变量基线等）均已修复并纳入回归。
- **环境说明**：P-01~P-04 需在链路吞吐 ≥1MB/s 的稳定压测环境中得出容量结论。
