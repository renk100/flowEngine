# flowEngine L1–L4 全景测试资产与复杂功能叠加规范库（随需求演进）

> **定位（随需求演进层）**：本文件与 [`test-plan.md`](test-plan.md) 共同构成随需求演进的业务测试资产——专门维护 **L1–L4 全量测试资产全景地图**、**21 类高价值复杂功能叠加场景规范（`C-01` ~ `C-21`，后续新需求按 `C-22+` 顺延追加）** 与**自动化覆盖缺口路线图**。
>
> **固定约定与硬性契约已统一抽离至固定层，请先遵守（本文件不再重复定义）**：
> - 测试目录总入口 & 需求迭代 5 步联动契约：[`README.md`](README.md)
> - L1–L4 分层、有效组合筛选原则、请求头/幂等约定、**17 项标准错误码**、**五项后置校验不变量**及 `C-NN` 编写模板：[`extending-tests.md`](extending-tests.md)
> - 全量基础用例编号矩阵与执行基线：[`test-plan.md`](test-plan.md)
> - 性能压测口径与实测基线：[`performance.md`](performance.md) | 脚本目录：[`../../scripts/README.md`](../../scripts/README.md) | 隔离基准：[`../../perf/README.md`](../../perf/README.md)

---

## 一、L1–L4 全量测试资产全景地图

> 执行前必须遵守 [`extending-tests.md`](extending-tests.md) 第四～六节的请求头（`X-Tenant-Id` / `X-Operator-Id` / `businessKey` / `commandId`）、17 项标准错误码与五项后置校验不变量。

### 1.1 L1：离线单元、组件与崩溃恢复测试（105 个 Java 测试类）

**运行方式**：全量 `mvn -o test`；定向 `mvn -o test -Dtest=<TestClass>`（秒级，零外部依赖）。

| 领域模块 | 核心测试类（`src/test/java/com/workflow/...`） | 验证重点 |
|---|---|---|
| **内核与 Token 树** | `DefaultWorkflowKernelTest`、`WorkflowKernelContractTest`、`KernelCommandSubmitterTest`、`KernelScheduleTest`、`ExecutionTokenModelTest`、`ExecutionTokenSerializationTest`、`DefaultExecutionTokenManagerTest`、`ExecutionTokenRepositoryTest` | Token 不可变快照、Run-to-completion、L1 缓存与 CAS |
| **网关与嵌套 Fork-Join** | `ParallelGatewayKernelTest`、`ConditionalGatewayTest`、`GatewayForkJoinDynamicCountTest`、`NestedForkJoinKernelTest`、`GatewayNodeExecutorTest`、`LoopGuardKernelTest`、`RealChainActivationTest` | 4 路嵌套 Parallel/Inclusive、正逆序到达、单分支内层 Join 直通、`loopGuard` 防死循环 |
| **审批、签核、退回、动态指派** | `ApprovalNodeExecutorTest`、`ApprovalPlannerTest`、`SignStrategyTest`、`DefaultPlannedActionApplierTest`、`ReturnAndDesignationTest`、`StartEndNodeExecutorTest`、`BatchTaskApprovalTest` | 会签/或签/比例签、前/后/并行加签与 `HANDOFF_TO_ADDER`、转办、`DIRECT_RETURN`/`SEQUENTIAL`/退回 `START`、`GATEWAY_BRANCH`/`ASSIGNEE` 指派、批量审批 |
| **可逆撤回** | `RecallServiceTest` | 同节点撤回、`SELF_ONLY` vs `ALL_NODE_TASKS`、未收敛 Join 撤回、跨子流程撤回、终态复活 |
| **子流程与多实例** | `SubProcessCoordinatorTest`、`SubProcessInstanceFlowTest`、`SubProcessKernelTest`、`SubProcessFlowKernelTest` | `ALL`/`ANY`/`M_OF_N`、`cancelRemainingOnComplete`、`waitForCompletion=false` 异步子流程、子退父 |
| **自动节点与超时调度** | `AutomaticNodeExecutorTest`、`AutomaticHandlerRegistryTest`、`JobSchedulerTest`、`TimeoutJobHandlerTest`、`EventDispatcherTest` | `AUTO_APPROVE`/`AUTO_REJECT`/`NOTIFY`、自动节点 fail-closed、定时租约领取 |
| **编译、FEEL、变量裁剪** | `CompilerPipelineTest`、`JsonDefinitionCompilerTest`、`ExpressionParserTest`、`ReturnAndDesignationCompilerTest`、`SyncChainDepthCompileValidationTest`、`VariableUsageAnalyzerTest` | 安全 FEEL 子集、`BigDecimal` 精度、脚本/反射拒绝、`USED_ONLY` 路径裁剪 |
| **分层表单与版本升级** | `FormModelingAndRevisionTest`、`FormBindingAndApprovalTest`、`DefinitionUpgradeAndBackfillTest` | 15 类字段 Schema、不可变发布、`HIDDEN` 剥离、会签三方合并/409、`v1→v2` 5 步回填与恢复 |
| **委托、权限与多租户** | `DelegationResolverTest`、`MyBatisDelegationRuleRepositoryTest`、`DelegationControllerTest`、`AllowListPermissionPolicyTest`、`TenantContextFilterTest`、`OperatorIdentityResolverTest` | 单跳委托、双发/独占、禁链式/自代理/跨租户、白名单权限 |
| **WAL、WriteBuffer、恢复、Disruptor** | `FileWalRepositoryTest`、`WalGroupCommitTest`、`WriteBufferTest`、`ChangeSetBatchTest`、`MySqlGroupCommitterTest`、`AsyncPipelineCommitterTest`、`RecoveryOrchestratorTest`、`SerialShardExecutorTest`、`AsyncTransitionFlowTest` | WAL 尾部损坏恢复、DB 基线+WAL 覆盖层重建、Disruptor 4.0 单写者与背压、异步续跑意图 |
| **契约、Mapper SQL、缓存、分片** | `DynamicSqlSyntaxTest`、`MapperAnnotationContractTest`、`PendingChangeStoreTest`、`L1ExecutionTokenCacheTest`、`NodeStateContainerManagerTest`、`MyBatisNodeStateRepositoryTest`、`IdempotencyGuardTest`、`RequestDeduplicationFilterTest`、`ModuloShardOwnershipTest`、`LocalOwnedIdAllocatorTest`、`NodeHeartbeatServiceTest` | `@Mapper` 契约、动态 SQL 防黏连与 `tenant_id` 约束、幂等/防抖、分片归属 |

### 1.2 L2：进程内全 HTTP 复合回归（MockMvc + 真实引擎管线，离线秒级）

**运行方式**：`mvn -o test -Dtest=ComprehensiveApiEndToEndTest,PortalFormAndUpgradeCompositeTest`

| 测试类 | 覆盖范围 |
|---|---|
| `ComprehensiveApiEndToEndTest` | `M-01`/`M-02`/`M-03`/`M-06`、`F-02`~`F-05`、`D-01`~`D-05`、`R-02`/`R-03`/`R-05`、`G-01`~`G-04`、`Z-02`~`Z-04` 全 HTTP 复合闭环 |
| `PortalFormAndUpgradeCompositeTest` | `W-06`：个人工作台 + 委托独立已读 + `USED_ONLY` 表单 + 撤回修订回滚 + 退回开始重提直送 + 会签三方合并 + 批量必填隔离 + `v1→v2` 升级恢复 |
| `ApiControllerContractTest` / `AuxiliaryEndpointsApiTest` / `GraphPreviewApiTest` / `MyWorkspaceControllerTest` / `DelegationControllerTest` / `ProcessDefinitionControllerTest` / `WorkflowInstanceControllerTest` / `PendingFeedAggregationTest` | REST 契约、404/403/409 错误码、`/graph-preview`、`/api/v1/my/**`、`/api/v1/delegations`、未刷盘待办聚合 |

### 1.3 L3：真实 HTTP 端到端功能与复合套件（Spring Boot + MariaDB + Redis）

#### A. 推荐主入口：`scripts/run_suite.py`（插件化、自动发现、**33** 条用例）

```bash
# 查看全部用例（离线可用）
python3 scripts/run_suite.py --list

# 按组并行跑 + 导出报告（必须传 --tenant-id）
python3 scripts/run_suite.py --group M,G --workers 4 --tenant-id legacy --report-md perf/results/suite.md
python3 scripts/run_suite.py --group W --tenant-id legacy
python3 scripts/run_suite.py --tag recall,composite --tenant-id legacy
python3 scripts/run_suite.py --case Z-02,Z-03,M-07,M-08,G-05 --tenant-id legacy
```

| 用例文件（`scripts/test_suite/cases/`） | 包含用例 ID | 覆盖主题 |
|---|---|---|
| `basic.py` | `U-01`, `A-01`, `A-03`, `B-01` | 定义部署查询、三人会签、或签作废、排他网关 FEEL |
| `return_designation.py` | `D-01`, `D-02`, `D-03`, `D-05` | 退回直送/顺序/退回 START+RESUBMIT、动态指派覆盖 FEEL |
| `fork_join_subprocess.py` | `F-02`, `F-03`, `F-04`, `F-05` | 三层嵌套 Fork-Join、单分支内层 Join 直通、同步 ANY 子流程取消、异步不阻塞子流程 |
| `graph_batch.py` | `G-01`, `G-02`, `G-03`, `G-04`, `G-05` | 运行图 5 态、批量审批或签 `WF-3203`、按 `taskId` 查任务、友好 404、**总览精确统计 `/overview/stats` 与跨实例批量审批** |
| `recall.py` | `R-01`, `R-02`, `R-03`, `R-05` | 同节点撤回、跨节点 `SELF_ONLY`/`ALL_NODE_TASKS`、Join 撤回边界、终态复活 |
| `composite.py` | `M-01`, `M-02`, `M-03`, `M-07`, `M-08` | 4 路嵌套+ANY 子流程、并行+异步子流程、FEEL+指派+全员撤回、**双发委托+前加签/HANDOFF+转交+防链式 (`M-07`)**、**前加签+转交+指派+退回直送 (`M-08`)** |
| `portal_form_upgrade.py` | `W-01`, `W-02`, `W-03`, `W-04` | 个人工作台已读隔离、分层表单不可变发布、表单绑定+HIDDEN 剥离、`v1→v2` 升级回填 |
| `enterprise_ext.py` | `Z-01`(门控), `Z-02`, `Z-03` | 多租户隔离（需 `WORKFLOW_TEST_MULTI_TENANT=true`）、单跳委托双发/独占/双撤回、在途待办同步 |

#### B. 其他 L3 脚本与门控 Java 套件

| 工具 | 命令 | 定位 |
|---|---|---|
| `scripts/api_functional_test.py` | `python3 scripts/api_functional_test.py --base-url http://127.0.0.1:8080` | 全接口完整性冒烟（定义、实例、任务、批量、集群、异步、管理面） |
| `scripts/functional_cases.py` | `python3 scripts/functional_cases.py --case uc11` | 旧版兼容业务场景脚本（自动部署临时父/子定义） |
| `ComprehensiveFlowSuiteTest` | `WORKFLOW_RUN_E2E_SUITE=true mvn -Dtest=ComprehensiveFlowSuiteTest test` | Java 67 基础场景全链路门控套件（U/I/A/B/C/S/X/E/T） |
| `RealWorkflowEndToEndTest` / `RealGraphPreviewHttpTest` / `ProductionAcceptanceTest` | 环境门控启用 | 真实数据库与生产验收门禁 |

### 1.4 L4：性能压测、长稳与故障恢复基准

| 工具 / 测试类 | 命令示例 | 定位 |
|---|---|---|
| `scripts/full_api_stress_test.py` | `python3 scripts/full_api_stress_test.py --base http://127.0.0.1:8080` | 全接口压力测试 + 运行图/子流程一致性断言 |
| `scripts/unified_pressure_test.py` | `python3 scripts/unified_pressure_test.py --mode start --requests 500 --concurrency 32` | 对应 `P-01`~`P-09`（`start`/`approve`/`approve-only`/`add-sign`/`strong-commit`） |
| `scripts/sustained_pressure_test.py` | `python3 scripts/sustained_pressure_test.py --mode approve --duration-s 90 --concurrency 32` | 长时稳态压测 |
| `scripts/action_query_pressure_test.py` | `python3 scripts/action_query_pressure_test.py --requests 200 --concurrency 32` | 转办/驳回/跳审/撤回动作矩阵 + 查询压测 |
| `scripts/async_pressure_test.py` | `python3 scripts/async_pressure_test.py --requests 500 --concurrency 32` | `ASYNC` 启动 + 激活意图续跑压测 |
| `scripts/api_pressure_test.py` | `python3 scripts/api_pressure_test.py` | 轻量启动压测 |
| `scripts/mysql_status_sampler.py` | 与压测脚本并行运行 | 采样 MariaDB fsync、锁等待、慢查询与吞吐 |
| `perf/run_baseline.py` / `run_reads.py` / `run_flow_scenarios.py` | 仅限隔离压测库（`WF_ALLOW_RESET_DB=1`） | 可清库的 8 写端点、9 读端点、9 种流程形状端到端基准 + DB 一致性对账 |
| Java 离线/真库基准 | `ThroughputAcceptanceTest`、`L1ExecutionTokenCacheTest`、`SerialShardExecutorBenchmarkTest`、`RealMySqlWalBenchmarkTest`、`LocalFileWalBenchmarkTest`、`WalBatchLimitProofTest` | 内核/缓存/Disruptor/WAL 极限吞吐与刷盘批量边界证明 |

---

## 二、复杂功能组合 / 叠加场景详细测试规范（`C-01` ~ `C-21`，随需求持续追加）

> 本节为每个高风险多特性叠加场景定义完整的**前置准备、执行步骤、核心预期、后置校验与测试要点**。新增功能时请按 [`README.md`](README.md) 的需求迭代联动契约与 [`extending-tests.md`](extending-tests.md) 的有效组合筛选原则及 `C-NN` 模板向后顺延追加（`C-22+`）。

---

### 场景 C-01：委托（双方可办 / 独占）+ 加签（BEFORE / AFTER / HANDOFF_TO_ADDER）+ 转交（TRANSFER）

> **核心代码依据**：`KernelCommandSubmitter.validateCommand`、`ApprovalNodeExecutor.actionPlannedActions`、`ApprovalNodeExecutor.activationIntents`、`PlannedActionApplier`。

#### 前置准备
1. **角色准备**（租户 `X-Tenant-Id: legacy`）：
   - `100`：原审批人 A
   - `200`：一跳代理人 B
   - `201`：同节点会签同伴（保证参与对象 ≥ 2 人）
   - `300`：转交目标 C；`400`：加签目标 D；`500`：二次转交目标 E；`600`：二跳链式代理人 F
   - `88`：白名单管理员（`strictTaskOwnership=false`）
2. **流程定义**：`START → ap1(COUNTERSIGN, assignees=[100, 201]) → END`。
3. **清理历史规则**：停用/禁用与 `100`/`200`/`300` 相关的旧委托规则，避免串扰。

#### 子场景 1A：双发委托（A→B）+ 前加签（`BEFORE` + `HANDOFF_TO_ADDER`）+ 转交（D→E）+ 驳回转最终决定
- **前置**：创建生效中的双发委托规则 `100 → 200`（`principalCanAct=true`，覆盖当前流程定义及 `APPROVE/REJECT/ADD_SIGN/TRANSFER/RECALL`），启动实例。
- **执行步骤与核心预期**：
  1. **查初始待办**：`ap1` 应生成 **3 条物理待办**（`100` 原任务 `T_A`、`200` 配对代理任务 `T_B` 且 `delegated=true, delegatorId=100`、`201` 正常任务 `T_201`），逻辑槽位仍为 2（`effectiveTaskCount=2`）。
  2. **B 对 `T_B` 发起前加签**：`operatorId=200` 调用 `POST /api/v1/tasks/{T_B}/add-sign`，`targetAssigneeId=400, position="BEFORE", addSignStrategy="BEFORE", addSignRejectPolicy="HANDOFF_TO_ADDER"` → 成功生成加签任务 `T_D`（`assigneeId=400`, `delegatorId=null`）。
  3. **验证前加签门控**：在 `T_D` 未处理前，`operatorId=200` 尝试审批 `T_B` → 拒绝 `409 / WF-3203`（`task is waiting for add-sign dependency`）。
  4. **验证重复 `HANDOFF_TO_ADDER` 限制**：对同一 `T_B` 再次发起 `HANDOFF_TO_ADDER` 加签 → 拒绝 `400 / WF-1001`（同一源任务只允许 1 个 `HANDOFF_TO_ADDER`）。
  5. **D 将加签任务转交给 E**：`operatorId=400` 调用 `POST /api/v1/tasks/{T_D}/transfer`，`targetAssigneeId=500` → `T_D` 置 `TRANSFERRED`，生成 `T_E`（`assigneeId=500`）。
  6. **E 驳回触发最终决定回流给 B**：`operatorId=500` 驳回 `T_E` → **节点不立即 `REJECTED`**；`T_E` 置 `REJECTED`，`T_B` 置 `VOIDED`，系统生成最终决定任务 `T_FINAL` 给加签发起人 `200`。
  7. **B 执行最终决定通过**：`operatorId=200` 审批通过 `T_FINAL` → 最终决定任务直接拥有当前节点终态决定权，`ap1` 置 `APPROVED`，剩余待办（`T_A`、`T_201`）作废，实例推进至 `COMPLETED`。
- **后置校验**：
  - 实例状态 `COMPLETED`，无残留 `ACTIVE/WAITING` Token，无 `PENDING` 任务；
  - `audit_log` 中第 2 步加签记录 `operatorId=200, delegatorId=100, delegationRuleId=ruleId`；第 7 步最终决定意见包含「加签最终决定：通过」。

#### 子场景 1B：双发委托（A→B）+ 转交（B→C）+ 防链式委托 + 白名单管理员兜底
- **前置**：保持双发委托 `100 → 200`，额外创建规则 `300 → 600`（测试 C 是否会被二跳链式代理）；启动新实例。
- **执行步骤与核心预期**：
  1. **B 转交代理任务给 C**：`operatorId=200` 对 `T_B` 执行 `TRANSFER(targetAssigneeId=300)` → `T_B` 置 `TRANSFERRED`，**A 的配对任务 `T_A` 自动 `VOIDED`**，生成 `T_C`（`assigneeId=300` 且**继承 `delegatorId=100, delegationRuleId=ruleId`**）。
  2. **原审批人 A 尝试操作已作废的 `T_A`**：返回 `409 / WF-3203`。
  3. **链式代理人 F（600）尝试代办 `T_C`**：被拦截返回 `403 / WF-3403`（`委托任务仅允许原审批人或第一跳代理人处理，禁止链式转委托`），即使存在 `300 → 600` 规则也不放行。
  4. **白名单管理员 `88` 处置 `T_C`**（当 `strictTaskOwnership=false`）：允许执行且审计记录**不写** `delegatorId`（若需测正常完结则改由 `300` 审批 `T_C` + `201` 审批 `T_201` → 实例 `COMPLETED`）。
  5. **规则禁用后历史代理任务边界**：禁用 `100 → 200` 规则后，已派发的 `T_C` 仍保留 `delegator_id=100`；非白名单第三方操作仍返回 `403 / WF-3403`，白名单管理员 `88` 仍可正常单审/批量审批。

#### 子场景 1C：独占委托（A→B）+ 后加签（`AFTER`）+ 撤回双权边界
- **前置**：创建独占委托 `100 → 200`（`principalCanAct=false`）；启动实例（`ap1` 配置 `recallStrategy=SELF_ONLY`）。
- **执行步骤与核心预期**：
  1. **仅派发代理任务**：`ap1` 仅生成 `T_B(assignee=200, delegator=100)` 与 `T_201`，**不为 `100` 生成待办**。
  2. **独占拦截**：`operatorId=100` 尝试对 `T_B` 执行 `APPROVE` / `ADD_SIGN` / `TRANSFER` → 全部返回 `403 / WF-3403`（`当前任务已独占委托给用户 200，委托生效期间原审批人不可操作`）。
  3. **B 执行 `AFTER` 加签给 D**：`operatorId=200` 对 `T_B` 加签 `400`（`position="AFTER", addSignStrategy="AFTER"`）→ B 先审批通过 `T_B`，节点保持 `RUNNING` 等待 `T_D`；随后 `201`、`400` 通过后流转。
  4. **撤回边界**：在 `ap1` 未收敛前（或 `ap1` 刚流转但下游未操作时），验证代理动作可由代理人 `200` 或原审批人 `100` 撤回（按 A2 业务约定，独占委托不拦截撤回），撤回后仅恢复实际操作者任务。

#### 测试要点与陷阱
- `PARALLEL` 加签策略**禁止**搭配 `HANDOFF_TO_ADDER`，必须报 `WF-1001`。
- `TRANSFER` 会继承 `delegatorId` 与 `delegationRuleId`，而 `ADD_SIGN` 派生的新任务 `delegatorId=null`。
- 批量审批接口（`/api/v1/tasks/batch-approve`）遇到 `DelegationForbiddenException` 必须透出真实原因而非覆盖为通用无权提示。

---

### 场景 C-02：比例签（0.66）+ 双发/独占委托 + 在途规则同步 + 批量审批 + 跨节点全员撤回

- **已有自动化**：L2 `ComprehensiveApiEndToEndTest`（`M-06`）、L3 `Z-02`/`Z-03`/`G-02`。
- **前置准备**：
  - 定义：`START → ap1(PERCENTAGE, threshold=0.66, assignees=[100, 101, 102], recallStrategy=ALL_NODE_TASKS) → ap2(OR_SIGN, assignees=[201, 202]) → END`。
  - 规则：先创建 `100 → 200` 双发规则，再于实例启动后动态创建 `101 → 203` 独占规则（验证在途自动转办）。
- **执行步骤与核心预期**：
  1. 启动后立即（未刷盘窗口）查询 `/api/v1/tasks?instanceId=<id>&status=0`：共 4 条物理待办（`100`/`200` 配对 + `101` + `102`），`200` 任务带 `delegated=true, delegatedFromUserId=100`。
  2. 为 `101` 创建独占委托 `101 → 203`：在途任务 `T_101` 自动置 `TRANSFERRED`，生成 `T_203(assignee=203, delegator=101)`；重复触发同步不产生重复任务。
  3. `200` 通过 `T_200`：`T_100` 自动 `VOIDED`；逻辑进度 `1/3 < 0.66`，节点保持 `RUNNING`（**验证分母未因双发膨胀为 4**）。
  4. `203` 通过 `T_203`：逻辑进度 `2/3 >= 0.66`，`ap1` 完成、`T_102` 作废、`ap2` 激活生成 `T_201`/`T_202`。
  5. **跨节点全员撤回**：`203` 撤回 `T_203` → `ap2` 的 `T_201`/`T_202` 全部作废，`ap1` 恢复 `T_200`/`T_203`/`T_102` 为待办，**且已竞争失败作废的 `T_100` 不得复活**。
  6. **批量审批叠加**：重审进入 `ap2` 后，使用 `POST /api/v1/tasks/batch-approve` 同批提交 `[T_201, T_202]` → 1 条成功、1 条明确返回 `WF-3203`（不静默跳过）；跨实例多组批量审批在非 `legacy` 租户下需正确透传 `X-Tenant-Id`。
- **后置校验**：WAL 重启水合（`NodeStateHydrator`）后 `delegationPeerMap` 完整还原、`effectiveTaskCount()` 仍为 3、无残留待办。

---

### 场景 C-03：FEEL 条件 + 动态指派覆盖 + 退回直送 / 退回 START 重提 + 运行图预览

- **已有自动化**：L2/L3 `M-03`、`D-01`~`D-05`、`G-01`；L1 `ReturnAndDesignationTest`。
- **前置准备**：
  - 定义：`START → ap1(可指派 gw1 分支与 ap2 审批人) → gw1(EXCLUSIVE: amount>=1000→ap2, else→ap3) → ap2(允许 USER_SELECT 退回 ap1/START) → ap3 → END`。
  - 启动变量 `{"amount": 500}`（按 FEEL 本应走 `ap3`）。
- **执行步骤与核心预期**：
  1. `ap1` 审批通过，同时提交 `designations=[{targetNodeKey:"gw1", values:["ap2"]}, {targetNodeKey:"ap2", values:["301"]}]`。
  2. **优先级验证**：尽管 `amount=500`，`gw1` 按 `GATEWAY_DESIGNATION` 覆盖 FEEL 命中 `ap2`，且 `ap2` 审批人为 `301`（覆盖静态配置）。
  3. 查 `/graph-preview`：`ap1=COMPLETED`、`ap2=ACTIVE`、`ap3=UNSTARTED`（非预测路径），路由来源标记正确。
  4. `301` 从 `ap2` 执行 `REJECT_TO_NODE(targetNodeDefKey="START", returnMode="DIRECT_RETURN")`：生成发起人 `START` 待办，`/graph-preview` 展示 `DIRECT_RETURN` 预测边指向 `ap2`。
  5. 发起人调用 `POST /api/v1/tasks/{startTaskId}/resubmit`（不与 `businessKey` 防抖冲突）→ **直达 `ap2` 跳过 `ap1` 与 `gw1`**。
  6. 若改为 `returnMode="SEQUENTIAL"` 退回 `ap1`，则重走 `ap1` 时重新提交新指派（如改指 `ap3`），最新指派覆盖旧指派。
- **后置校验**：`return_route` 消费后置 `CONSUMED`；若节点被 `REJECT`/`WITHDRAW` 终结，悬空直送栈自动 `CANCELED`。

---

### 场景 C-04：4 路嵌套 Fork-Join + 同步 `ANY` / 异步不阻塞子流程 + 正逆序到达 + 未收敛 Join 撤回

- **已有自动化**：L1 `NestedForkJoinKernelTest`、`SubProcessCoordinatorTest`；L2/L3 `M-01`、`M-02`、`F-02`~`F-05`、`R-03`。
- **前置准备**：
  - 拓扑：外层 `PARALLEL(fork0)` 分出两路：
    - 支路 1：内层 `INCLUSIVE(inc1)` 分出 2 路审批 + 1 路多子流程节点（3 个子流程，`completionPolicy=ANY, cancelRemainingOnComplete=true`）→ 内层 `JOIN(join1)`；
    - 支路 2：审批节点 `outerAp`（可叠加异步子流程 `waitForCompletion=false`）→ 外层 `JOIN(join0)` → `END`。
- **执行步骤与核心预期**：
  1. **正序验证（先内后外）**：完成 3 路子流程中的 1 个 → 其余 2 个兄弟子流程自动 `CANCELED`；完成内层两审批 → `join1` 收敛后推进到 `join0` 等待（此时外层未完成，`join0` **不得提前放行**）。
  2. **未收敛 Join 撤回验证**：撤回已到达 `join0` 的内层末节点审批 → 撤回成功并撤销 `join_arrival` 记录；重新审批后再次到达 `join0`。
  3. **外层完成收敛**：完成 `outerAp` → `join0` 放行至 `END`，实例 `COMPLETED`。此时再尝试撤回任一到达 `join0` 的节点 → 拒绝 `409 / WF-3204`。
  4. **逆序验证（先外后内）**：新实例先完成 `outerAp` 到达 `join0`，再完成内层 + 子流程 → 同样正常收敛无死锁、无 `WAITING` 滞留。
  5. **异步子流程父先终态验证**（`waitForCompletion=false`）：父节点拉起异步子流程后立即放行至 `END`（父实例 `COMPLETED`）；随后审批完成子流程 → 子实例 `COMPLETED`，且父子关系表状态收敛为终态，**不得**滞留 `CREATED` 或误触发父流程报错。
- **后置校验**：`fork_group_state`、`join_arrival`、全部 Token 均收敛终态；模拟 WAL 宕机恢复（半途在 `join0` 等待态重启）后不丢等待配额、不重复 Fork。

---

### 场景 C-05：个人工作台 + 分层表单（`USED_ONLY`/`HIDDEN`）+ 会签三方合并/冲突 + 批量审批必填隔离 + 撤回回滚

- **已有自动化**：L1 `FormModelingAndRevisionTest`、`FormBindingAndApprovalTest`、`MyWorkspaceControllerTest`；L2 `PortalFormAndUpgradeCompositeTest`（`W-06`）；L3 `W-01`~`W-03`。
- **前置准备**：
  - 发布表单 `expense_form v1`（含主字段 `amount`、`remark`、`secretField`、子表 `items`≤20 行、计算字段 `total=sum(items.price*items.qty)`）。
  - 流程定义配置 `variableMode=USED_ONLY`（仅网关引用 `total`），`ap1` 为双人会签，字段权限：`secretField=HIDDEN`、`remark=EDITABLE(required=true)`、`amount=READONLY`。
- **执行步骤与核心预期**：
  1. 发起时传入未引用字段 `unusedNoise` 与原始 `items`：服务端重算 `total`，`unusedNoise` 被裁剪不进入 `form_variable` 热层。
  2. **工作台与独立已读**：`100` 与代理人 `200` 分别访问 `/api/v1/my/tasks` 仅见各自权限内任务；`200` 标记已读后，`100` 视角仍为未读。
  3. **`HIDDEN` 剥离**：GET 表单数据返回中 `secretField` 被服务端剥离；提交修改 `READONLY`/`HIDDEN` 字段被拒绝。
  4. **会签三方合并与 409 冲突**：基于同一 `baseRevisionId`，操作人 1 改字段 A、操作人 2 改字段 B → 自动三方合并成功；若同时修改同一字段 A → 后提交方返回 `409` 冲突提示。
  5. **批量审批必填隔离**：批量审批中 1 条任务缺必填字段 `remark` → 该条返回 `WF-1001`，同批其余合规任务照常成功。
  6. **驳回跳过必填 & 撤回修订回滚**：驳回默认不强制校验必填；撤回已提交表单的审批动作后，表单活跃修订指针回滚到 `previousRevisionId`。
- **后置校验**：无孤儿 `STAGED` 修订残留；退回 `START` 后发起人可编辑表单并 `RESUBMIT`。

---

### 场景 C-06：在途流程版本升级（`v1 → v2`）+ 5 步变量回填 + 网关重评估 + WAL 宕机恢复

- **已有自动化**：L1 `DefinitionUpgradeAndBackfillTest`、`PortalFormAndUpgradeCompositeTest`；L3 `W-04`。
- **前置准备**：
  - `v1` 定义：`START → ap1 → gw1(amount>=1000→highAp, else→lowAp) → END`；启动实例停在 `ap1`（或挂起在 `gw1`）。
  - `v2` 定义：新增条件变量 `riskLevel`（无默认值或需回填），调整下游节点。
- **执行步骤与核心预期**：
  1. **差异对比与 Dry-Run**：调用 diff 与 dry-run 接口，返回兼容状态、需回填变量清单；对处于**未收敛 Fork-Join** 的实例，预检与执行均显式拒绝。
  2. **幂等升级与 5 步回填**：带唯一 `job_key` 提交升级 → 重复提交同 `job_key` 幂等返回不重复执行；按 5 步优先级回填变量，未齐变量写入 `pendingBackfillVars`。
  3. **网关重评估**：停在条件网关的实例因回填变量满足 `v2` 新条件，在同一原子 `ChangeSet` 内自动推进并激活新节点任务。
  4. **审批补录缩减清单**：后续审批提交补齐 `pendingBackfillVars` 中的字段后，清单自动缩减为空。
  5. **模拟宕机恢复**：升级 WAL 确认但未刷 DB 时重启 → `RecoveryOrchestrator` 重建后实例定义版本仍为 `v2`、`pendingBackfillVars` 与新激活任务不丢失。

---

### 场景 C-07：多租户隔离 + 幂等/防抖 + 并发竞态 + 总览统计（`/api/v1/overview/stats`）

- **前置准备**：准备两个租户 `tenant-a` 与 `tenant-b`，各自部署定义并启动实例。
- **执行步骤与核心预期**：
  1. **跨租户隔离**：用 `X-Tenant-Id: tenant-b` 查询/审批/撤回/查运行图 `tenant-a` 的实例或任务 → 返回 `404 / WF-1404` 或空列表，严禁串租户读写；跨租户配置委托规则无效。
  2. **幂等与防抖**：
     - 2 秒内同载荷两次 `start`（未换 `businessKey`）→ 第二次 `409 / WF-1053`；
     - 同 `commandId` 同载荷重放 `approve` → 返回缓存成功、`audit_log` 不重复；
     - 同 `commandId` 改 `opinion` 或 `action` 重放 → 返回 `409 / WF-1051`。
  3. **同任务/同或签节点并发双审**：2 线程同时审批同一任务或同一或签节点的两条任务 → 恰好 1 次成功，另 1 次明确返回 `409 / WF-3203`（不得双放行或出现 `WF-3301`）。
  4. **总览统计准确性与延迟**：
     - `GET /api/v1/overview/stats`（分别带 `tenant-a`/`tenant-b`）精确区分两租户的在途/完成/异常实例数与待办/已完成任务数，不受 200 条列表上限截断；
     - 缓存命中与后台异步刷新期间响应 `< 10ms`；`GET /api/v1/tasks?status=0&limit=8` 命中 `idx_task_tenant_status_id` 毫秒级返回。

---

### 场景 C-08：ASYNC 异步续跑 + 失败意图告警与人工重试 + WAL 恢复

- **前置准备**：部署 `transitionMode=ASYNC` 流程定义；可借助 L1 故障注入或真实服务触发激活意图。
- **执行步骤与核心预期**：
  1. 正常 `ASYNC` 发起/审批：HTTP 请求在决策单元 WAL 确认后即刻返回；后台 `AUTO_ACTIVATE` 在同一实例分片内消费 `activation_intent`（`PENDING → DONE`），自动推进到下一人工节点或 `END`。
  2. 异常退避与耗尽告警：连续失败达 `INTENT_MAX_ATTEMPTS=5` 后，意图置 `status=4 (FAILED)`，`instance_flag.has_pending_error` 置 `1`；`/api/v1/overview/stats` 中 `failedActivationIntents` 与 `instanceAbnormal` 同步递增。
  3. 管理员重试：调用管理面重试接口将 `FAILED` 重置为 `PENDING` 并重新排队续跑，恢复正常推进。
  4. 宕机恢复：写完决策 WAL 尚未刷入 `activation_intent` 表时宕机重启，恢复扫描重建并补投意图，不丢节点激活也不重复建任务。

---

### 场景 C-09：超时自动处理（`AUTO_APPROVE`/`AUTO_REJECT`/`NOTIFY`）+ 转办 + 加签 + 退回重入（滞后定时器拦截）

> **核心代码依据**：`ApprovalNodeExecutor.expandTimeoutCommands`、`appendTimeoutSchedule`、`applyDesignations`（`onlyTimeoutApproves`）。

- **前置准备**：
  - 定义：`START → ap1(会签 [100, 101]，timeoutPolicy={enabled:true, afterSeconds:5, action:AUTO_APPROVE, notifyEnabled:true}，配置必填动态指派) → ap2 → END`。
- **执行步骤与核心预期**：
  1. **转办后超时展开**：`100` 将种子任务 `T_100` 转办给 `300`（`T_300`），`101` 对 `T_101` 执行 `AFTER` 加签给 `400`（`T_400`）；超时触发 `TIMEOUT_TRIGGER(timeoutTaskIds=[T_100, T_101])` → 因 `T_100` 已 `TRANSFERRED`，超时自动覆盖该节点全部当前待办（`T_300`、`T_101`、`T_400`）并折算为真实 `APPROVE`。
  2. **超时跳过人工必填指派**：纯 `TIMEOUT_TRIGGER` 折算的 `AUTO_APPROVE` 不因未提交人工 `designations` 报错，正常流转至 `ap2` 并写入 `TASK_TIMEOUT_NOTIFICATION` 事件与「超时自动通过（处理 N 条待办任务）」审计。
  3. **滞后定时器防串周期**：在另一实例中，`ap1` 在超时前已完成并由 `ap2` 退回重新激活了新周期 `ap1`（生成新任务 `T_new1`/`T_new2`）；此时上一周期的滞后定时器触发（携带旧 `timeoutTaskIds=[T_old1, T_old2]`）→ 因旧种子任务均不属于当前 `NodeState`，**静默丢弃、不误审批新周期任务、不写空审计**。
  4. **`NOTIFY` 与 `AUTO_REJECT` 分支**：`NOTIFY` 仅发通知事件、任务保持 `PENDING`；`AUTO_REJECT` 折算为 `REJECT` 按签核策略终结节点。
- **后置校验**：`scheduled_job` 领取租约正确推进，节点终态后无残留未收敛超时任务。

---

### 场景 C-10：嵌套退回直送栈（A→B→C→D）+ 历史审批人（`HISTORICAL_APPROVERS`）+ 顺序/驳回清栈

> **核心代码依据**：`ApprovalNodeExecutor.applyDirectReturnIfActive`、`cancelDanglingReturnRoutesOnTerminal`、`KernelCommandSubmitter.buildExecutionOverrides`。

- **前置准备**：
  - 定义：`START → apA(assignees=[100]) → apB(assignees=[101]) → apC(assignees=[102]) → apD(assignees=[103]) → END`，其中 `apB`/`apD` 配置 `returnPolicy={mode:USER_SELECT, assigneeMode:HISTORICAL_APPROVERS}`。
- **执行步骤与核心预期**：
  1. 第一轮流转：`apA` 由 `100` 转办给 `305` 后由 `305` 通过；`apB` 由 `101` 通过；`apC` 由 `102` 通过，到达 `apD`。
  2. **嵌套两层直送栈**：
     - `apD` 执行 `REJECT_TO_NODE(target="apB", returnMode="DIRECT_RETURN")` → 入栈 `apD→apB`；
     - `apB` 未通过前再次执行 `REJECT_TO_NODE(target="apA", returnMode="DIRECT_RETURN")` → 栈顶入栈 `apB→apA`，且因 `HISTORICAL_APPROVERS`，`apA` 新任务派给历史实际通过人 **`305`**（而非静态 `100`）。
  3. **逐层出栈直送**：`305` 通过 `apA` → 消费栈顶直达 `apB`；`101` 通过 `apB` → 消费下一层直达 `apD`（**跳过 `apC`**）；`103` 通过 `apD` → `COMPLETED`。
  4. **清栈边界**：在另一实例入栈 `apD→apB` 后，若 `apB` 改为 `SEQUENTIAL` 退回 `apA`，或 `apB` 直接 `REJECT`/`WITHDRAW`，则悬空直送栈全部置 `CANCELED`，重审后按正常顺序流转不再误直送。
  5. **ASYNC 模式校验**：在 `transitionMode=ASYNC` 下退回 `apA`，异步续跑激活 `apA` 时同样能从活跃退回路由还原 `HISTORICAL_APPROVERS`（`305`）。
- **后置校验**：`return_route` 表无残留 `ACTIVE` 记录；`/graph-preview` 在直送待消费期间明确标出 `DIRECT_RETURN` 预测边。

---

### 场景 C-11：子流程跨实例退回/跳回主流程 + 并行兄弟分支 + 跨子流程可逆撤回

> **核心代码依据**：`KernelCommandSubmitter.applyParentReturnTargetIfNeeded`、`SubProcessCoordinator`、`RecallService`。

- **前置准备**：
  - 主流程：`START → parentAp0 → subNode(调用子流程 childDef，completionPolicy=ANY, cancelRemainingOnComplete=true) → parentAp1 → END`（可扩展为外层 `PARALLEL` 叠加兄弟支路）。
  - 子流程 `childDef`：`START → childAp1 → childAp2 → END`。
- **执行步骤与核心预期**：
  1. 主流程通过 `parentAp0` 进入 `subNode`，拉起子实例 `C1`（若为多子流程则同时拉起 `C2`）。
  2. **子退父 / 子跳父**：在 `C1` 的 `childAp1` 执行 `REJECT_TO_NODE(targetNodeDefKey="parentAp0")`（目标不在子定义但在父定义中）→ `C1` 自动打标 `EXTRA_PARENT_RETURN_TARGET="parentAp0"` 并以 `REJECTED` 终态收口（`JUMP_TO_NODE` 为 `CANCELED`）；发出的 `SUB_PROCESS_COMPLETED` 事件驱动父流程回调，将父 Token 移回 `parentAp0` 重新生成待办，并异步取消未完成兄弟子实例 `C2`。
  3. **上游跨子流程撤回**：父流程重新通过 `parentAp0` 再次拉起新子实例 `C3`（`C3` 内任务尚未操作）→ 在父流程撤回 `parentAp0` 的审批任务 → `C3` 自动被取消，父流程恢复 `parentAp0` 待办。
  4. **子流程已操作拦截**：若 `C3` 内 `childAp1` 已被审批，父流程再撤回 `parentAp0` 必须拒绝 `409 / WF-3204`。
- **后置校验**：所有被取消子实例与父子关系表状态均为终态，无孤儿活跃子流程。

---

### 场景 C-12：审批改量 + 挂起条件网关唤醒重评估 + 自环条件路由与 `loopGuard` 边界

> **核心代码依据**：`KernelCommandSubmitter.reassessPendingGateways`、`ApprovalNodeExecutor.applyConditionalTarget`、`LoopGuardExceededException`。

- **前置准备**：
  - 定义 A（跨分支唤醒）：`START → PARALLEL(fork0)` 分两路：支路 1 直接进入 `gw1(EXCLUSIVE: ready==true→branch1Ap)`（初始 `ready=false` 挂起）；支路 2 进入 `branch2Ap` → `JOIN(join0)` → `END`。
  - 定义 B（自环 + 限次）：`START → loopAp(loopGuard=3，条件出边 round<3→loopAp，默认出边→END)`。
- **执行步骤与核心预期**：
  1. **挂起网关唤醒**：定义 A 启动后 `gw1` 无命中分支保持挂起，无报错；审批 `branch2Ap` 时携带 `variables={"ready": true}` → 同一 `ChangeSet` 触发 `reassessPendingGateways` 唤醒 `gw1` 激活 `branch1Ap`，**且不会误唤醒已 Fork 的 `fork0` 锚点 Token（防重复 Fork）**；完成 `branch1Ap` 后 `join0` 收敛 `COMPLETED`。
  2. **自环正常收敛**：定义 B 中 `loopAp` 第 1 次审批带 `round=1`、第 2 次带 `round=2` 均重新激活自身（NodeState 重建但保留乐观锁版本号，不发生落库版本冲突）；第 3 次带 `round=3` 走默认边至 `END`。
  3. **`loopGuard` 熔断**：若持续传 `round=1` 触发第 4 轮自环 → 立即拦截返回 `422 / WF-2201`（不可重试），防止死循环拖垮分片 Worker。
- **后置校验**：`form_variable` 持久值与最终变量帧一致；无多余 `VOIDED` 任务或重复 Fork Token。

---

### 场景 C-13：多实例（`MULTI_INSTANCE`）× 会签/比例签 × 终态复活撤回（`allowRecallAfterComplete`）

> **核心代码依据**：`KernelCommandSubmitter.completeAndContinueParentScope`、`reconcileAutoNodeStatusVersions`、`RecallService`。

- **前置准备**：
  - 定义：`START → multiNode(MULTI_INSTANCE, 2 个目标，内嵌会签/比例签，allowRecallAfterComplete=true) → END`。
- **执行步骤与核心预期**：
  1. 启动后生成 2 个并行子 Scope（`MI-1`、`MI-2`），各自包含 2 名审批人；分别以正序/逆序完成 `MI-1` 与 `MI-2` → 父 Scope 自动收敛并推进至 `END`，实例进入 `COMPLETED`。
  2. **终态复活**：由 `MI-2` 末票审批人调用 `POST /api/v1/tasks/{id}/recall`（`X-Operator-Id > 0`, `{"reason":"复核修正"}`）→ 实例从 `COMPLETED` 复活为 `RUNNING`，恢复对应任务为 `PENDING`。
  3. **复活后二次终态（乐观锁版本校准）**：重新审批通过该任务再次推进至 `END` → `reconcileAutoNodeStatusVersions` 自动校准已落库 `END` 节点的 `expectedVersion`，顺利再次落库为 `COMPLETED` 无乐观锁冲突。
  4. **权限边界**：`X-Operator-Id=0` 或非原操作人/非有效代理人尝试终态撤回 → 返回 `403 / WF-3403` 或 `409 / WF-3204`。
- **后置校验**：复活再完成后 `execution_token` 全为终态、`node_aggregate.version` 连续递增。

---

### 场景 C-14：自动节点（`SERVICE_TASK`/`SCRIPT`/`TIMER`）× 不可逆撤回拦截 × 编译校验（fail-closed）

> **核心代码依据**：`AutomaticNodeExecutor`、`AutomaticHandlerRegistry`、`KernelCommandSubmitter.containsIrreversibleAutoNode`。

- **前置准备**：
  - 定义 A：`START → ap1 → svc1(SERVICE_TASK, 已注册幂等 Handler) → ap2 → END`。
  - 定义 B：引用未注册 Handler 的 `SERVICE_TASK`；定义 C：自动节点输出变量名与绑定表单字段重名。
- **执行步骤与核心预期**：
  1. **fail-closed 校验**：部署/启动定义 B（缺处理器）拒绝报错；部署定义 C（变量重名）编译期返回 `400 / WF-3001`。
  2. **不可逆撤回拦截**：定义 A 中 `ap1` 审批通过后自动执行 `svc1` 并激活 `ap2`；此时撤回台账 `ActionRecallRecord.hasIrreversibleSideEffect=true`。尝试撤回 `ap1` 任务 → 即使 `ap2` 尚未被操作，仍明确拒绝 `409 / WF-3204`（禁止回滚已发生的外部副作用）。
  3. **下游节点正常撤回**：在 `ap2` 完成前或仅撤回 `ap2` 自身（不跨越 `svc1`）时按正常规则处理。
- **后置校验**：外部 Handler 仅执行 1 次（不因撤回失败或幂等重放重复调用）。

---

### 场景 C-15：集群分片归属路由（`WF-3102`）+ 持久化背压（`WF-3501`）+ 死信隔离 + WAL 尾部损坏恢复

> **核心代码依据**：`ModuloShardOwnership`、`SerialShardExecutor`、`WriteBuffer`、`FileWalRepository`、`RecoveryOrchestrator`。

- **前置准备**：L1/L4 混沌测试环境（`ModuloShardOwnershipTest`、`SerialShardExecutorTest`、`WriteBufferTest`、`FileWalRepositoryTest`、`RecoveryOrchestratorTest`）。
- **执行步骤与核心预期**：
  1. **非本地分片路由**：向非 owner 节点提交属于其他分片的实例命令 → 返回 `409 / WF-3102`（`retryable=false`），明确指示转发 owner，不伪装为 `WF-3501`。
  2. **队列/WAL/连接池背压**：Disruptor RingBuffer、WriteBuffer 或 HikariCP 达高水位时 → 非阻塞快速失败返回 `503 / WF-3501`（`retryable=true`），同 `commandId` 重试可正常接续。
  3. **单条坏消息死信隔离**：WriteBuffer 同批刷盘中 1 个实例持续触发永久存储异常 → 该实例隔离进入 `dead_letter` 并墓碑化，同批次其他正常实例照常提交成功。
  4. **WAL 尾部损坏截断恢复**：模拟进程强杀导致 WAL 尾部半写记录 → `FileWalRepository` 自动截断损坏尾部，保留全部已确认 LSN 并通过 `RecoveryOrchestrator` 完整重建内存态。

---

### 场景 C-16：加签（`BEFORE`）+ 转交（`TRANSFER`）+ 动态指派（审批人/网关分支）+ 退回直送（`DIRECT_RETURN` + `HISTORICAL_APPROVERS`）+ 重审改指派

> **核心代码依据**：`ApprovalNodeExecutor.actionPlannedActions`、`applyDesignations`、`applyDirectReturnIfActive`、`resolveActivationAssignees`。
> **已有自动化**：L3 `scripts/test_suite/cases/composite.py`（`M-08`）。

- **前置准备**：
  - 定义：`START → ap1(会签 [88, 100]，可指派 gw1 分支与 highAp/lowAp 审批人) → gw1(EXCLUSIVE: amount>=1000→highAp, else→lowAp) → highAp / lowAp(配置 returnPolicy={mode:USER_SELECT, assigneeMode:HISTORICAL_APPROVERS}) → finalAp → END`。
  - 启动变量 `{"amount": 2500}`（按 FEEL 本应走 `highAp`）。
- **执行步骤与核心预期**：
  1. **前加签 + 转交**：`ap1` 中 `100` 对自身任务 `T_100` 发起前加签（`position=BEFORE, strategy=BEFORE`）给 `400` → `100` 在门控解除前审批被拒 `WF-3203` → `400` 将加签任务转交（`TRANSFER`）给 `500` → `500` 审批通过解除 `T_100` 门控。
  2. **动态指派覆盖 FEEL**：`88` 通过、`100` 通过并提交 `designations`（指定 `gw1` 走 `lowAp`，指定 `lowAp` 审批人为 `301`）→ 覆盖 FEEL 与静态审批人，激活 `lowAp(assignee=301)`。
  3. **退回直送 + 历史审批人**：`301` 在 `lowAp` 执行 `REJECT_TO_NODE(target="ap1", returnMode="DIRECT_RETURN")` → `ap1` 激活给上一轮实际审批通过人，`return_route` 入栈 `lowAp → ap1`；`/graph-preview` 展示 `DIRECT_RETURN` 预测边。
  4. **重审直送完成**：`ap1` 再次审批通过 → 消费直送栈**跳过 `gw1` 直接回到 `lowAp`**，最终经 `finalAp` 收敛 `COMPLETED`。
- **后置校验**：实例终态干净、`return_route` 置 `CONSUMED`、审计完整记录前加签→转交→指派→退回直送→重审闭环。

---

### 场景 C-17：跳审（`JUMP_TO_NODE`）+ 悬空直送栈 / 动态指派 + 运行图预览（`/graph-preview`）+ 撤回边界

> **核心代码依据**：`ApprovalNodeExecutor.actionPlannedActions`、`InstanceGraphPreviewService`、`RecallService`。

- **前置准备**：
  - 定义：`START → ap1 → ap2 → ap3 → END`（支持 `ap3` 退回 `ap1` 直送，且允许跳审）。
- **执行步骤与核心预期**：
  1. **常规跳审**：在 `ap1` 执行 `JUMP_TO_NODE(target="ap3")` → `ap1` 源任务置 `VOIDED`、节点置 `JUMPED`，直接激活 `ap3`（`ap2` 无待办）；`/graph-preview` 中 `ap3=ACTIVE`、`ap2=UNSTARTED`。
  2. **跳审撤回**：在 `ap3` 未操作前撤回 `ap1` 的跳审动作 → `ap3` 待办作废、`ap1` 恢复为 `PENDING`。
  3. **直送栈叠加跳审**：若先由 `ap3` `DIRECT_RETURN` 退回 `ap1`（存在悬空直送栈），再在 `ap1` 直接跳审至 `ap2`（或 `ap3`），验证不触发误直送回旧目标且流转至 `END` 收敛无残留。
- **后置校验**：无僵尸待办与悬空活跃路由，审计明确记录「跳审至节点 xxx」。

---

### 场景 C-18：或签（`OR_SIGN`）部分驳回未终态 + 剩余审批人转交 / 加签 / 委托代办 + 最终收敛

> **业务意义**：或签节点有 3 名审批人（100/101/102）时，仅 1 人驳回**不会**结束流程，剩余审批人可继续转交、加签或由代理人代办；与「已终态驳回后乱点」有本质区别。

- **前置准备**：
  - 定义：`START → orAp(OR_SIGN, assignees=[100, 101, 102]) → END`；配置双发委托 `101 → 201`。
- **执行步骤与核心预期**：
  1. `100` 驳回 `T_100` → `T_100` 置 `REJECTED`，**节点与实例保持 `RUNNING`**（或签需全部驳回才终结）。
  2. `201`（作为 `101` 的代理人）将代理任务转交（`TRANSFER`）给 `300` → `T_101` 配对任务自动 `VOIDED`，`T_300` 继承 `delegatorId=101`。
  3. `300` 对 `T_300` 发起 `BEFORE` 加签给 `400` → `400` 通过解除门控 → `300` 通过 → 或签达标，`T_102` 自动 `VOIDED`，实例 `COMPLETED`。
  4. **对照分支（全员驳回终态）**：新实例中 `100`、`201`、`102` 依次驳回 → 前两次均保持 `RUNNING`，第 3 次驳回后节点与实例进入 `REJECTED`。
- **后置校验**：对照两种终态均无残留 `PENDING` 任务，代理转交审计保留 `delegatorId=101`。

---

### 场景 C-19：流程定义停用与多版本并行（`v1` 停用 + `v2` 上线）+ 在途旧实例继续流转（委托/加签/退回）

> **核心代码依据**：`ProcessDefinitionService`、`ProcessDefinitionDisabledException (WF-3205)`、`ProcessDefinitionRegistry`。

- **前置准备**：
  - 同 `keyName` 部署 `v1`（2 节点）与 `v2`（3 节点，新增审批节点与条件分支）；先用 `v1` 启动在途实例 `I_v1`。
- **执行步骤与核心预期**：
  1. **停用 `v1` 拦截新发起**：停用/删除 `v1` 定义后，尝试再以 `v1` 发起实例 → 返回 `409 / WF-3205`（或删除后 `404 / WF-1404`）。
  2. **在途旧实例不受影响**：`I_v1` 继续按 `v1` 编译快照执行加签、转交、退回、委托代办直至 `COMPLETED`，不会串读 `v2` 拓扑。
  3. **新版本并行运行**：同时以 `v2` 发起 `I_v2`，按 `v2` 3 节点拓扑独立流转完成，两版本互不干扰。
- **后置校验**：`I_v1` 与 `I_v2` 的 `/graph-preview` 分别严格对应各自绑定的 `(processDefId, definitionVersion)`。

---

### 场景 C-20：个人工作台（`/api/v1/my/**`）+ 发起人退回 `START` 重提编辑表单 + 委托待办聚合 + 跨动作独立已读

> **核心代码依据**：`MyWorkspaceController`、`TaskReadStateMapper`、`StartNodeExecutor`。

- **前置准备**：绑定表单 `expense_form v1` 的流程 `START → ap1([100], 允许退回 START) → ap2([101]) → END`；配置双发委托 `101 → 201`。
- **执行步骤与核心预期**：
  1. 发起人 `88` 发起实例 → `/api/v1/my/initiated`（`X-Operator-Id: 88`）可见该在途实例。
  2. `100` 在 `ap1` 退回至 `START` → 发起人 `88` 在 `/api/v1/my/tasks` 收到 `START` 重提待办；修改表单字段后调用 `resubmit` 重新流转。
  3. `ap1` 通过进入 `ap2` 后，`101` 与代理人 `201` 分别调用 `/api/v1/my/tasks` 均可见各自配对待办；`201` 标记已读后，`101` 仍为未读。
  4. `201` 审批通过后，`201` 在 `/api/v1/my/done` 可见该已办记录，`/api/v1/my/cc` 按契约返回空列表；非法 `X-Operator-Id <= 0` 拒绝。
- **后置校验**：`task_read_state` 按 `(tenant_id, user_id, task_id)` 隔离无串扰，表单数据保留重提修改后的最新版本。

---

### 场景 C-21：包容网关（`INCLUSIVE_GATEWAY`）动态分支数（单命中退化直通 vs 多命中真 Fork）+ 审批改量 + `JOIN` 动态汇聚

> **核心代码依据**：`GatewayNodeExecutor`、`GatewayForkJoinDynamicCountTest`、`DefaultWorkflowKernel`。

- **前置准备**：
  - 定义：`START → preAp → incGw(INCLUSIVE: flagA==true→apA, flagB==true→apB, flagC==true→apC) → joinGw(JOIN) → END`。
- **执行步骤与核心预期**：
  1. **单命中退化直通**：`preAp` 审批携带 `flagA=true, flagB=false, flagC=false` → `incGw` 仅激活 `apA`（不 Fork 多余子 Token），`apA` 通过后直接穿过 `joinGw` 完成 `COMPLETED`（绝不等待未激活的 `apB`/`apC` 死锁）。
  2. **双命中动态 Fork-Join**：新实例 `preAp` 携带 `flagA=true, flagB=true, flagC=false` → `incGw` 仅 Fork 2 路（`apA`/`apB`），`fork_group_state.expectedCount=2`；`apA` 先完时 `joinGw` 保持 `WAITING`，`apB` 完成后立即放行至 `COMPLETED`（不等待未激活的 `apC`）。
  3. **三命中全开 + 正逆序**：`flagA=flagB=flagC=true` 时 3 路全部完成后放行。
- **后置校验**：3 种动态分支数下均无残留 `WAITING` Token，`/graph-preview` 对未命中分支准确标记 `UNSTARTED`。

---

## 三、当前自动化覆盖状态与后续补齐路线图

为保持 L1–L4 闭环完整，以下标注近期已落地项与剩余优先缺口（新需求按 [`README.md`](README.md) 联动契约同步追加）：

| 编号 | 目标层级 | 对应组合 | 状态与说明 |
|---|---|---|---|
| **M-07** | L3 (`scripts/test_suite/cases/composite.py`) | **C-01** | **已落地**：双发委托 + `BEFORE/HANDOFF_TO_ADDER` 加签 + 转交 + 防链式 `WF-3403` + 最终决定闭环 |
| **M-08** | L3 (`scripts/test_suite/cases/composite.py`) | **C-16** | **已落地**：前加签 `BEFORE` + 转交 `TRANSFER` + 动态指派覆盖 FEEL + 退回直送 `DIRECT_RETURN` + 运行图预览 |
| **G-05** | L3 (`scripts/test_suite/cases/graph_batch.py`) | **C-07** | **已落地**：总览精确统计 `/api/v1/overview/stats` 契约、`/api/v1/tasks?status=0&limit=8` 与跨实例批量审批 |
| **M-09** | L2 + L3 (`composite.py`) | **C-09 / C-10 / C-18** | 待补齐：转办+加签超时展开与滞后定时器拦截、两层嵌套 `DIRECT_RETURN` 直送栈、或签部分驳回+转交+加签+委托 |
| **M-10** | L2 + L3 (`composite.py`) | **C-11 / C-12 / C-17** | 待补齐：子流程跨实例退父 + 兄弟取消 + 跨子流程撤回、审批改量唤醒挂起网关 + 自环 `WF-2201`、跳审+直送栈撤回 |
| **Z-01 转正** | L3 (`enterprise_ext.py`) | **C-07** | 待转正：多租户全链路稳定后，将 `Z-01` 从环境变量门控转为默认必跑用例 |
| **L3 权限环境对齐** | L3 (`scripts/run_suite.py`) | 全部 L3 | 运行全量 33 条 L3 用例前，确保本地 `8080` 的 `WORKFLOW_ALLOWED_OPERATOR_IDS` 覆盖套件操作人集合，避免 `WF-3403` 误报 |

> 执行命令速查见 [`README.md`](README.md) 第三节。
