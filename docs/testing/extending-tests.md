# 测试固定约定、契约与扩展编写规范（人 / AI 共用）

> **定位（固定约定层）**：本文件是 flowEngine 测试体系中**长期稳定的硬性规范与唯一契约源**——涵盖 L1–L4 分层定位、编号与标签规则、有效组合筛选原则、请求头与幂等契约、17 项标准错误码、五项后置校验不变量及 L1/L2/L3/`C-NN` 编写模板。
>
> - 测试目录总入口与需求迭代联动契约：[`README.md`](README.md)
> - 随需求演进的用例编号矩阵：[`test-plan.md`](test-plan.md)
> - 随需求演进的复杂叠加组合库（`C-01` ~ `C-NN`）：[`comprehensive-test-playbook.md`](comprehensive-test-playbook.md)
> - 仓库总规范：[`../../AGENTS.md`](../../AGENTS.md)

---

## 一、四层测试金字塔与新测试放置决策

| 层级 | 适用验证内容 | 放置位置 | 运行方式 |
|---|---|---|---|
| **L1 单元与组件** | 纯逻辑、签核策略、FEEL、Disruptor、Mapper 动态 SQL、模拟 WAL 宕机恢复（离线秒级） | `src/test/java/com/workflow/.../*Test.java` | `mvn -o test -Dtest=YourTest` |
| **L2 进程内全 HTTP 复合** | 无需 DB/Redis 的完整 Controller → Kernel → WAL → WriteBuffer → 查询链路复合回归（离线秒级） | `src/test/java/com/workflow/acceptance/ComprehensiveApiEndToEndTest.java` 或专题复合测试类 | `mvn -o test -Dtest=ComprehensiveApiEndToEndTest` |
| **L3 真实 HTTP 端到端** | 面向真实运行服务（MariaDB + Redis）的业务与复合验收（插件化自动发现） | `scripts/test_suite/cases/*.py` | `python3 scripts/run_suite.py --case <ID>` |
| **L4 性能与故障恢复** | 大并发吞吐、P99、长稳、强一致刷盘、真实宕机 Replay 基准 | `scripts/*_pressure_test.py` 或 `perf/` | 见 [`../../scripts/README.md`](../../scripts/README.md) |

---

## 二、编号体系与标签注册表

### 2.1 用例编号（`<GROUP>-<NN>`）

> 具体已分配编号以 [`test-plan.md`](test-plan.md) 为准；本表仅固定分组前缀含义，新增用例在对应分组内顺延递增，**严禁改动既有编号**。

| 前缀 | 组名 | 适用范围 |
|---|---|---|
| `U` / `I` / `A` / `B` / `C` / `S` / `X` / `E` / `T` / `P` | 基础核心组 | 定义管理、实例生命周期、审批与签核策略、基础网关、回签/跳转/撤回、基础子流程、基础组合、异常一致性、超时/自动节点、性能压测 |
| `R` | 任务/动作级可逆撤回 | `SELF_ONLY` / `ALL_NODE_TASKS`、未收敛 Join 到达撤回、跨子流程撤回、终态复活 |
| `D` | 退回与动态指派 | `DIRECT_RETURN` / `SEQUENTIAL` / 退回 `START` + `RESUBMIT`、审批人/网关分支动态指派 |
| `F` | 嵌套 Fork-Join 与多子流程 | 多层嵌套 Parallel/Inclusive、单分支内层 Join 直通、同步 `ANY`/`M_OF_N` 与异步不阻塞子流程 |
| `G` | 运行图、批量审批、总览与交互契约 | `/graph-preview`、批量审批、按 `taskId` 查询、总览精确统计 `/overview/stats`、友好 404 |
| `Q` | 内核、表达式、委托与恢复基础 | 安全 FEEL、Disruptor 4.0、单跳委托规则、委托持久化与 WAL 宕机恢复 |
| `M` | **3+ 特性同图复合叠加** | 跨审批/网关/子流程/委托/加签/转交/退回/指派/撤回的复杂端到端组合 |
| `W` | **个人工作台、分层表单与版本升级** | `/api/v1/my/**`、表单 Schema/权限/三方合并、`v1→v2` 升级与变量回填 |
| `Z` | 企业级治理扩展 | 多租户 `X-Tenant-Id` 隔离、委托代办/在途同步/撤回与链式边界 |
| `C-NN` | **跨特性叠加规范编号** | 仅用于 [`comprehensive-test-playbook.md`](comprehensive-test-playbook.md) 的业务组合设计规范，可映射到一个或多个 L1/L2/L3 自动化用例 |

### 2.2 标准标签（`tags`）

统一使用小写连字符标签，便于 `run_suite.py --tag` 精准过滤：

`smoke`、`composite`、`recall`、`return`、`designation`、`fork-join`、`subprocess`、`async`、`graph-preview`、`batch`、`overview`、`delegation`、`add-sign`、`transfer`、`feel`、`recovery`、`enterprise`、`portal`、`form`、`upgrade`、`slow`

---

## 三、有效组合筛选原则（高价值链路 vs 无意义噪音）

设计或评审复合叠加场景（`M` 组与 `C-NN`）时，必须遵守**「真实业务可达、状态机有意义」**原则：

- **剔除无意义死胡同组合**：例如实例已因驳回进入终态（`REJECTED`）后用户再点击「同意 / 加签 / 转交」——真实业务流与 UI 在终态已关闭，这类仅在 L1/L2 保留单行状态守卫断言（`WF-3202`），**不得**包装为复杂叠加场景。
- **真正有价值的「驳回后继续流转」特例**：
  1. **或签（`OR_SIGN`）部分驳回未终态**：多人或签中仅部分人驳回时节点仍 `RUNNING`，剩余审批人继续转交、加签、委托或通过；
  2. **加签 `HANDOFF_TO_ADDER` 驳回回流**：加签人驳回不终结节点，而是回流最终决定任务给加签发起人；
  3. **配置驳回路由或退回前置节点（`REJECT_TO_NODE`）**：退回后经 `DIRECT_RETURN` / `SEQUENTIAL` / `START+RESUBMIT` 继续流转；
  4. **终态复活撤回（`allowRecallAfterComplete=true`）**：正常结束后在允许策略下撤回复活重审。

---

## 四、运行环境、请求头与幂等强制契约

| 项目 | 约定 / 默认值 | 说明与常见踩坑 |
|---|---|---|
| JDK / Maven | 目标字节码 `release 21`（本地运行 JDK `27.0.1.1`），Maven `3.9+` | 离线执行 L1/L2 用 `mvn -o test`；检查日志无 `sun.misc.Unsafe` 告警 |
| 本地服务地址 | `http://127.0.0.1:8080` | L3/L4 需先启动 Spring Boot + MariaDB 10.11（单节点可用 `WORKFLOW_ROUTE_INDEX_LOCAL_ONLY=true` 跳过 Redis） |
| `X-Tenant-Id` | **必填**（如 `legacy`、`t-demo`） | 缺失返回 `400 / WF-1001`；所有业务读写、委托、批量审批、总览统计均按租户隔离 |
| `X-Operator-Id` | 操作人正整数 ID（默认白名单含 `0,88`） | `POST /tasks/{id}/recall` 与 `/api/v1/my/**` **强制要求 `> 0`**；L3 涉及多业务操作人（`100,101,200...`）时需保证白名单覆盖 |
| `businessKey` | 每次 `instances/start` 必须唯一 | 服务端存在 **2 秒请求指纹防抖**，同载荷重复发起会触发 `WF-1053` |
| `commandId` | 每次写命令必须唯一（测幂等除外） | 同 `commandId` 同载荷返回缓存成功；同 `commandId` 不同载荷返回 `WF-1051` |
| 撤回请求体字段 | `{"reason": "..."}` | **不是** `opinion`；接口为 `POST /api/v1/tasks/{taskId}/recall` |

---

## 五、标准错误码与 HTTP 状态契约（基于 `WorkflowExceptionHandler`）

编写或执行异常断言时，必须校验**精确错误码**（禁止只判 `success=false`）：

| 错误码 | HTTP | 可重试 | 典型触发场景 |
|---|---:|---|---|
| `WF-1001` | 400 | 否 | 参数校验失败、缺 `X-Tenant-Id`/`commandId`、表单必填缺失、`USER_SELECT` 缺 `returnMode`、任务不属于活跃节点、`PARALLEL` 加签搭配 `HANDOFF_TO_ADDER` |
| `WF-1051` | 409 | 否 | 幂等冲突：相同 `commandId` 提交了不同载荷 |
| `WF-1053` | 409 | 否 | 2 秒内相同指纹重复发起防抖拦截 |
| `WF-1404` | 404 | 否 | 流程定义、流程实例、运行图或接口路由不存在（禁止退化为 `WF-3301`） |
| `WF-2201` | 422 | 否 | 自环/循环超过 `loopGuard` 上限 |
| `WF-3001` | 400 | 否 | 流程定义 JSON 非法、无 `loopGuard` 环路、未发布表单绑定、变量重名等编译期拒绝 |
| `WF-3101` | 409 | 否 | 多活动节点未指定 `nodeId`（目标歧义） |
| `WF-3102` | 409 | 否 | 实例归属其他集群节点（需按 `instanceId` 转发，不可盲目重试） |
| `WF-3201` | 409 | 是 | ExecutionToken CAS 并发冲突 |
| `WF-3202` | 409 | 否 | 实例已终态（`COMPLETED`/`REJECTED`/`CANCELED`/`TERMINATED`）继续提交命令 |
| `WF-3203` | 409 | 否 | 节点/任务已终态重复审批、或签并发竞争落败、`BEFORE` 加签门控未完成（`task is waiting for add-sign dependency`） |
| `WF-3204` | 409 | 否 | 任务级撤回条件不满足（如 Join 已收敛放行、存在不可逆自动节点、下游已操作） |
| `WF-3205` | 409 | 否 | 使用已停用/已删除流程定义发起实例 |
| `WF-3403` | 403 | 否 | 无权操作、独占委托阻塞原审批人、链式委托 `A→B→C` 拒绝（委托类拒绝必须保留原始可读文案） |
| `WF-3501` | 503 | 是 | 队列满 / WAL 或 WriteBuffer 背压 / 连接池压力 |
| `WF-3502` | 503 | 是 | MySQL 死锁或瞬时存储故障 |
| `WF-3301` | 500 | 是 | 未预期内部异常（**正常测试中出现即视为缺陷**） |

---

## 六、通用五项后置校验不变量 & 准出标准（DoD）

每个核心功能或复合叠加用例执行完毕后，必须按需满足以下 **5 项不变量**（同时作为 PR 合入的五要素准出标准）：

1. **终态干净不变量**：实例进入 `COMPLETED`/`REJECTED`/`CANCELED`/`TERMINATED` 后，无残留 `ACTIVE`/`WAITING`/`JOINING` Token，无僵尸 `PENDING` 任务（`waitForCompletion=false` 的异步子流程需单独校验父子关系收敛）。
2. **审计与委托归属准确**：`GET /api/v1/instances/{id}/records` 中 `operatorId`、`action`、`opinion` 准确；代理动作必须记录 `delegatorId` 与 `delegationRuleId`，原审批人亲办或白名单管理员兜底**不得**误写委托字段。
3. **运行图与动作上下文一致**：`/api/v1/instances/{id}/graph-preview` 的 5 态（`COMPLETED`/`ACTIVE`/`WAITING`/`PREDICTED`/`UNSTARTED`）及路由来源（`UNKNOWN`/`CONDITION_EVAL`/`GATEWAY_DESIGNATION`/`DIRECT_RETURN`）与 `/action-context` 一致；前端 JS 改动通过 `node --check`。
4. **未刷盘窗口强一致**：刚发起/刚审批/刚派发双发委托后的毫秒级窗口内，`/tasks`、`/status`、`/detail`、`/sub-processes`、`/my/**` 必须叠加 `PendingChangeStore` / `PendingTaskFeed` 返回最新状态，不得因异步刷盘滞后返回旧态或 `WF-1404`。
5. **WAL 落库与恢复无损（Recovery-First）**：无 `dead_letter` 死信、无残留 `pending_change` 积压；凡新增运行时状态字段，必须在 L1 通过 `RecoveryOrchestrator`（DB 基线 + 未落库 WAL 覆盖层）验证重启后状态等价、不重复合并、不丢配额、不死锁。

> 附加要求：**参与对象完整性**（核心节点原则上 ≥2 处理人 / ≥2 分支 / ≥2 子流程）与**正逆序/并发边界**（并行与嵌套分支测正逆序、重复/冲突提交快速失败）。

---

## 七、编写模板（L3 / L1 / L2 / `C-NN` 叠加规范）

### 7.1 L3 Python 用例模板（零侵入自动发现）

**只需在 `scripts/test_suite/cases/` 下新建 `*.py` 文件或追加函数，无需修改 runner 或任何注册表！** 启动时会自动通过 `pkgutil` 发现所有 `@case`。

```python
# scripts/test_suite/cases/my_feature.py
from test_suite.client import WorkflowClient
from test_suite.definitions import DefinitionCache, feel_gateway_def
from test_suite.registry import case


@case(
    id="M-09",
    group="M",
    title="自定义复合场景标题",
    tags=["composite", "feel"],
    description="说明叠加了哪些特性与核心断言。",
)
def test_my_composite(client: WorkflowClient, defs: DefinitionCache) -> None:
    # 1. 线程安全复用流程定义缓存（并发 --workers N 时只部署一次）
    def_info = defs.ensure("feel-gw", "FEEL 网关测试", feel_gateway_def)

    # 2. 启动实例（client 自动生成唯一 businessKey 防 WF-1053 防抖）
    inst_id = client.start_instance(
        def_info["id"],
        def_info["version"],
        variables={"amount": 5000, "level": "P7"},
    )

    # 3. 使用自适应退避等待，严禁写死 time.sleep(1)
    tasks = client.await_pending_tasks(inst_id, node_key="highAp", min_count=1)
    client.approve(tasks[0]["id"], opinion="通过")

    # 4. 使用通用不变量断言
    client.await_status(inst_id, "COMPLETED")
    client.assert_terminal_clean(inst_id)
```

### 7.2 L1 模拟重启恢复测试要点

1. 执行到关键中间态（如嵌套 Fork-Join 半途、未收敛 Join、异步子流程已派发但未完成、版本升级未刷盘）。
2. 从内存 `ChangeSet` 提取 DB 基线 + 未落库 WAL 覆盖层。
3. 构造全新 `DefaultWorkflowKernel` 实例并调用 `RecoveryOrchestrator`（及 `seedForkGroup` / `seedForkGroupMeta` / `seedJoinArrival`）。
4. 继续推进剩余命令，断言最终结果与未宕机一致、无重复合并、不丢配额、不死锁。

### 7.3 L2 `ComprehensiveApiEndToEndTest` 复合场景要点

- 复用类内已有辅助方法：`registerDef`、`startViaHttp`、`approveTask`、`pendingTasksOfNode`、`getGraphPreview`、`getSubProcesses`、`drainSubProcessEvents`、`flushAndWait`。
- 若包含**子流程完成回调**，在子流程末节点审批后调用 `drainSubProcessEvents()` 模拟事件派发。
- 所有 `assert` 附带中文上下文信息，方便排查失败原因。

### 7.4 `comprehensive-test-playbook.md` 新增 `C-NN` 叠加场景模板

```markdown
### 场景 C-NN：<特性A> + <特性B> + <特性C>

> **核心代码依据**：`ClassA.method`、`ClassB.method`。
> **已有自动化**：L2 `...` / L3 `...`（待补齐则写「待补齐」）。

- **前置准备**：租户、操作人/白名单、流程定义拓扑、委托/表单/超时策略。
- **执行步骤与核心预期**：
  1. 步骤 1 → 精确预期（含状态、任务变化或精确错误码 `WF-XXXX`）。
  2. 步骤 2 → ...
- **后置校验**：对应第六节五项不变量中本场景的关键落库/审计/运行图/恢复校验项。
- **测试要点与陷阱**：容易遗漏的并发、权限、租户或状态机边界。
```

---

## 八、L3 高性能与并发编写规范

- **定义缓存**：一律通过 `defs.ensure(key, name, builder)` 部署，避免每个用例重复部署拖慢执行。
- **自适应轮询**：使用 `client.await_until` / `await_status` / `await_pending_tasks`（30ms 起步、1.5x 退避、上限 400ms），比固定 `sleep(1)` 快一个数量级且不压垮后端。
- **Keep-Alive 连接池**：`WorkflowClient` 为每线程独立复用 HTTP 长连接，支持 `--workers N` 安全并发；切勿在用例里自行 `import requests` 创建短连接。
- **无状态与隔离**：用例之间不得共享实例 ID 或修改全局配置；所有 `commandId`/`businessKey` 使用 `client.new_command_id()` / `client.new_business_key()`。
- **报告留档**：CI 或验收执行时加 `--report-json perf/results/suite.json --report-md perf/results/suite.md`（`perf/results/` 已 gitignore）。
