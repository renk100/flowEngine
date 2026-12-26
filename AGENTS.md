# flowEngine 工程贡献与改造强制规范（统一入口）

本仓库是一个高并发、多特性叠加的工作流引擎。**任何功能都不是孤立存在的——牵一发而动全身。**
本文件是仓库根目录唯一的开发与评审规范入口，所有开发者与 AI 助手在设计、修改、评审、测试或提交代码时，必须无条件遵守。

---

## 一、核心思维：功能叠加与全链路影响面排查

在修改任何一个节点、任务、动作、网关、子流程、表达式、队列或持久化表之前，**必须先自查以下 5 条链路**：

1. **命令入口与并发模型**：
   - `SerialShardExecutor`（Disruptor 4.x RingBuffer + 每分片 `ArrayBlockingQueue` + CAS 单写者）：同实例命令必须严格串行、跨分片并行；严禁在分片 Worker 内同步 `resolve` 另一个可能落入同分片的命令（防自死锁，级联操作须走异步或调用线程分阶段）。
   - 幂等性（`IdempotencyGuard`）、背压拒绝（`tryPublishEvent` 非阻塞 `RejectedExecutionException`）与优雅停机不能退化。
2. **内核调度与 Token 树不变量**：
   - `DefaultWorkflowKernel`、`ExecutionToken`、`KernelCommandSubmitter`：关注嵌套 Fork-Join 的 `parentTokenId` 回挂、内层网关锚点终态化、单分支内部 Join 的拓扑直通、终态实例不残留 `ACTIVE`/`WAITING` Token、跨节点不误触发 `LoopGuardExceededException`。
   - `propagateParentCompletion` 绝不能沿网关第一条出边推进并行/包容网关锚点 Token。
3. **WAL + 内存 + DB 读写叠加一致性**：
   - 任何新状态字段都必须随同一个 `ChangeSet` 原子提交到 WAL，并同步覆盖：`PendingChangeStore`（未落库增量）、`WriteBuffer`/`MyBatisStorageSink`（批量落库）、读路径 pre/post 双快照合并（防刷盘驱逐竞态）。
4. **运行图预览与前后端契约一致**：
   - 改动路由、变量、动态指派、退回直送、子流程同步/异步或审批策略时，同步核对 `InstanceGraphPreviewService`、`TaskQueryController`（`/action-context`）、`graph.js`、`designer.js`、`instances.js`、`tasks.js`、`app.css`。
5. **向后兼容与历史数据安全**：
   - 新增流程定义字段必须提供安全默认值（如 `waitForCompletion=true`、`cancelRemainingOnComplete=true`、`recallStrategy=SELF_ONLY`），保证存量 JSON 定义与在途旧实例不崩不偏。

---

## 二、多特性交互排查矩阵（改一项必查相邻项）

实现前必须明确每种组合的优先级、任务作废范围、节点/实例终态、审计记录与恢复事实来源：

| 当你修改… | 必须连带排查的叠加特性 |
| --- | --- |
| **网关 / Join / Fork** | 多层嵌套 Fork-Join、先内后外 vs 先外后内到达顺序、单分支排他/包容内层 Join、未收敛 Join 到达记录的撤回、异步子流程穿过 Join、`DROP_TERMINATED` 分支剔除 |
| **审批策略（或签/会签/比例签）** | 加签/转办/委托叠加、退回前置（`DIRECT_RETURN` / `SEQUENTIAL` / 退回 `START` + `RESUBMIT`）、跳审、任务级撤回（`SELF_ONLY` / `ALL_NODE_TASKS`）、超时自动通过/驳回、批量审批并发与或签 `WF-3203` |
| **子流程（内联 / 独立实例）** | 同步等待 vs 异步不阻塞（`waitForCompletion`）、`ALL` / `ANY` / `M_OF_N` 与 `cancelRemainingOnComplete`、父流程先终态后异步子流程回调关系收敛、子流程跳回父流程（`JUMP_TO_NODE`）、跨子流程撤回与终态复活 |
| **动态指派 / 退回直送** | 审批人指派 + 网关分支指派（优先级高于 FEEL 条件表达式）、多次指派以最新为准、退回后重走覆盖、`/graph-preview` 对 `UNKNOWN` / `CONDITION_EVAL` / `GATEWAY_DESIGNATION` / `DIRECT_RETURN` 的一致性 |
| **表达式 / 组织 / 委托 / 多租户** | FEEL 编译期安全拒绝与 `BigDecimal` 精度、缺失路径判 `null`、`X-Tenant-Id` 边界隔离、单跳委托（禁链式/自代理/跨租户）、`DelegationRuleMapper` 等新 Mapper 必须显式标注 `@Mapper` 与 `tenant_id` 约束 |

---

## 三、宕机重启与崩溃恢复强制清单（Recovery-First）

凡涉及运行时状态变更，必须回答：**「如果进程恰好在这一步写完 WAL、尚未刷入 MySQL 时宕机重启，系统会怎样？」**

- 新引入的内存状态不能是唯一事实来源；必须随 `ChangeSet` 持久化，并在 `RecoveryOrchestrator` 中合并 **DB 基线 + 未落库 WAL 覆盖层** 重建（参考 `fork_group_state`、`join_arrival`、`seedForkGroup`、`seedForkGroupMeta`、`seedJoinArrival`）。
- 嵌套/复合状态恢复后（如半途嵌套 Fork-Join + 子流程 + 未收敛 Join + 动态指派 + 退回路由栈），必须保持与未宕机前一致的等待阈值、父子归属和路由优先级。
- 异步副作用（拉起子流程、取消兄弟子流程、事件 Outbox 回调、超时扫描）必须具备**幂等性与陈旧回调拦截**（如终态关系忽略重复回调、父流程已终态时异步子流程仍收敛关系终态）。
- 新增后台扫描/任务通道必须定义**「领取租约 + 崩溃回收」**（参考 `scheduled_job` / `event_outbox` 的 `claimed_at` 模式）。

---

## 四、开发环境与快速启动

- **JDK**：目标兼容 **JDK 21**（`record` / `sealed` / `switch` 表达式等现代语法，Maven 编译目标 `release 21`）；本地运行 `JAVA_HOME=/Users/renk/Library/Java/JavaVirtualMachines/openjdk-27.0.1.1/Contents/Home`。
- **Maven**：`3.9+`。
- **数据库**：**MariaDB 10.11**（推荐，Flyway 迁移使用 MariaDB 兼容的幂等 DDL）或 **MySQL 8.x**（需将 `ADD COLUMN IF NOT EXISTS` / `CREATE INDEX IF NOT EXISTS` 改为等价写法）。
- **Redis 7**（可选：单节点可用 `WORKFLOW_ROUTE_INDEX_LOCAL_ONLY=true` 完全跳过）。
- **启动方式**：
  ```bash
  mvn spring-boot:run             # Flyway 自动建表/迁移；控制台 http://localhost:8080
  ```
  自有数据库/Redis 可在根目录创建 `application-local.yml`（已 gitignore）覆盖连接配置，或使用 `WORKFLOW_DB_HOST` / `WORKFLOW_DB_PASSWORD` 等环境变量（优先级更高）。

---

## 五、复合型测试与收尾验证必跑清单

1. **禁止只写孤立单测**：新增或改造核心能力时，除本功能单测外，**必须补充功能叠加的复合场景测试**（例如：`并行 + 嵌套包容 + 多子流程 ANY 取消 + 双层 Join`、`并行分支 + 异步子流程 + 兄弟汇聚`、`动态指派 + FEEL 条件 + 退回直达/退回顺序 + 运行图预测`、`未收敛 Join + 撤回 + 再通过放行`）。
2. **必须覆盖乱序与边界**：不同分支到达顺序（正序/逆序）、同批命令、并发重复/冲突提交、空/缺失/非法输入快速失败、作用域与有效期边界。
3. **必须覆盖模拟重启恢复**：验证新内核/新容器仅通过 DB + WAL 恢复接口重建后，叠加状态仍正确推进且不重复合并/不丢配额/不死锁。
4. **Mapper 与动态 SQL 校验**：新增或修改 MyBatis Mapper 必须检查 `@Mapper` 注解、动态 SQL 拼接空白（防 `?AND` / `)WHERE` 黏连）及 `tenant_id` 条件（参考 `DynamicSqlSyntaxTest`）。
5. **构建、测试与回归命令**：
   ```bash
   mvn -q verify                   # 编译 + 全量测试（CI 使用同一命令）
   mvn -o test -Dtest=SomeTest     # 离线定向单测
   mvn -o test                     # 离线全量测试（须 0 failures / 0 errors）
   mvn -o package -DskipTests      # 确认构建产物正常
   ```
   - 80+ 环境门控用例（真实 DB/WAL/端到端）默认跳过；需要时通过环境变量显式启用（见 `src/test/java/com/workflow/acceptance/`）。
   - 改动核心路径（内核/提交器/落库链路）时，请同时运行：
     - `python3 scripts/run_suite.py --group M --workers 4`（插件化复合端到端套件；扩展指南见 `docs/testing/extending-tests.md`）
     - `python3 scripts/api_functional_test.py`（全接口功能验证）
     - `python3 scripts/sustained_pressure_test.py --mode start --duration-s 60`（稳态压测）
   - 前端改动必跑 `node --check <modified.js>`；
   - 依赖或启动路径改动必检查 JDK 27 运行日志无弃用/非法访问告警；
   - 若无法执行某项验证（如外部服务未启动），必须在回复/PR 中如实标注，绝不虚报。

---

## 六、技术栈与代码纪律

- **关键依赖约定**：Spring Boot `4.2.1`、Jackson 3（`tools.jackson.*`）、MyBatis `4.1.0`（项目无 `@MapperScan`，**每个 Mapper 接口必须显式加 `@Mapper`**）、LMAX Disruptor `4.x`（基于 `VarHandle`，禁止退回 3.x）。
- **不可变优先**：内核状态（`ExecutionToken`、`CompiledDefinition` 等）使用 `record` 快照，变更通过 `withXxx` 派生新对象。
- **错误语义**：可重试（`WF-3501` 等）与不可重试（`WF-3101` / `WF-3102` / `WF-3202` / `WF-3203` / `WF-3204` 等）必须严格区分，禁止把路由/业务冲突伪装成“系统繁忙”，禁止吞错或静默跳过。
- **性能约定**：大表查询必须走索引且可用 `EXPLAIN` 验证；热点写入走批量管线，避免逐条循环 IO。
- **注释与日志**：关键方法写明“为什么”（设计动机/权衡/历史缺陷），复杂分支按步骤编号；日志只打关键状态边界与异常原因，严禁记录敏感变量值、凭据或认证头。
- **提交粒度**：一个提交解决一件事；核心行为变更附测试；不擅自改动与当前任务无关的模块或历史文件。

---

## 七、架构入口与提交 PR

| 主题 | 文档 |
|---|---|
| 总览与配置 | `README.md` |
| 全部文档索引 | `docs/README.md` |
| 多节点部署 | `docs/operations/multi-node-deployment.md` |
| 架构演进 | `docs/architecture/target-architecture.md` |
| 生产运维 | `docs/operations/production-runbook.md` |
| 测试体系总入口（固定约定 × 迭代联动） | `docs/testing/README.md` |
| 测试固定约定、错误码与扩展模板 | `docs/testing/extending-tests.md` |
| 统一测试计划与用例矩阵（随需求演进） | `docs/testing/test-plan.md` |
| L1–L4 全景测试与功能叠加库（随需求演进） | `docs/testing/comprehensive-test-playbook.md` |

提交 PR 流程：
1. Fork 并新建分支（`feat/xxx`、`fix/xxx`）；
2. 保证 `mvn -q verify` 通过；
3. PR 描述包含：问题背景、方案、行为差异（如有）、测试证据（命令与输出摘要）。
