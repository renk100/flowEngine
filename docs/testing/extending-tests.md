# 测试用例扩展与维护指南（人 / AI 共用）

> 本指南定义如何在 flowEngine 中快速、规范、无冲突地新增单元、复合 HTTP 与真实端到端测试。
> 统一测试矩阵与验收口径见 [`test-plan.md`](test-plan.md)；仓库总规范见根目录 [`../../AGENTS.md`](../../AGENTS.md)。

---

## 一、快速决策：新测试放在哪一层？

| 你想验证的内容 | 放置位置 | 运行方式 |
|---|---|---|
| 纯逻辑、算法、策略、FEEL、Disruptor、Mapper SQL、模拟重启恢复 | `src/test/java/com/workflow/.../*Test.java`（L1） | `mvn -o test -Dtest=YourTest` |
| 无需 DB/Redis 的完整 REST Controller → Kernel → WAL → WriteBuffer → 查询链路复合回归 | `src/test/java/com/workflow/acceptance/ComprehensiveApiEndToEndTest.java`（L2） | `mvn -o test -Dtest=ComprehensiveApiEndToEndTest` |
| 面向真实运行服务（MariaDB + Redis）的端到端验收 / 回归用例 | `scripts/test_suite/cases/*.py`（L3 插件化自动发现） | `python3 scripts/run_suite.py --case <ID>` |
| 大并发吞吐、P99、稳态、强一致刷盘基准 | `scripts/unified_pressure_test.py` 或 `perf/`（L4） | 见 [`../../scripts/README.md`](../../scripts/README.md) |

---

## 二、编号与标签规范

### 2.1 场景编号（`<GROUP>-<NN>`）

| 前缀 | 组名 | 示例 |
|---|---|---|
| `U` / `I` / `A` / `B` / `C` / `S` / `X` / `E` / `T` / `P` | 既有基础定义、实例、审批、网关、跳转、子流程、组合、异常、超时、性能组 | `U-01`, `A-03`, `B-01` |
| `R` | 任务/动作级可逆撤回（`SELF_ONLY` / `ALL_NODE_TASKS` / 未收敛 Join / 跨子流程 / 终态复活） | `R-01` ~ `R-05` |
| `D` | 退回前置节点（`DIRECT_RETURN` / `SEQUENTIAL` / `START` + `RESUBMIT`）与动态指派 | `D-01` ~ `D-05` |
| `F` | 嵌套 Fork-Join、单分支内层 Join 直通、多子流程同步/异步 | `F-01` ~ `F-06` |
| `G` | 运行图预览（`/graph-preview`）、批量审批、`taskId` 搜索、404 契约 | `G-01` ~ `G-04` |
| `Q` | 安全 FEEL、Disruptor 4.0、单跳委托、崩溃恢复、委托任务持久化恢复 | `Q-01` ~ `Q-05` |
| `M` | **3+ 特性同图复合叠加场景** | `M-01` ~ `M-06` |
| `Z` | 企业级扩展预留槽（多租户 `X-Tenant-Id`、委托代办/在途同步/撤回边界） | `Z-01` ~ `Z-04` |

### 2.2 标准标签（`tags`）

统一使用小写连字符标签，便于 `--tag` 精准过滤：

`smoke`、`composite`、`recall`、`return`、`designation`、`fork-join`、`subprocess`、`async`、`graph-preview`、`batch`、`feel`、`recovery`、`enterprise`、`slow`

---

## 三、写用例前必查清单（复合思维 + Recovery-First）

1. **查叠加矩阵**：参考 `AGENTS.md` 第二节，确认当前功能与哪些相邻特性交互（网关/审批/子流程/指派/表达式/租户），列出至少 1 个 `M` 组复合场景。
2. **查顺序与边界**：并行/嵌套分支是否测了正序与逆序？是否测了重复提交、冲突提交（如或签 `WF-3203`）、非法/缺失输入？
3. **查不变量**：终态实例是否校验无残留 `ACTIVE`/`WAITING` Token、无僵尸 `PENDING` 任务（异步不阻塞子流程除外）？
4. **查契约**：涉及路由/变量/指派/退回/子流程时，是否同步校验 `/graph-preview` 与 `/action-context`？
5. **查恢复**：凡新增运行时状态字段，在 L1 补充「仅通过 DB 基线 + 未落库 WAL 覆盖层重建新内核」的模拟重启断言。

---

## 四、模板：零侵入新增 L3 Python 用例

**只需在 `scripts/test_suite/cases/` 下新建 `*.py` 文件或追加函数，无需修改 runner 或任何注册表！** 启动时会自动通过 `pkgutil` 发现所有 `@case`。

```python
# scripts/test_suite/cases/my_feature.py
from test_suite.client import WorkflowClient
from test_suite.definitions import DefinitionCache, feel_gateway_def
from test_suite.registry import case


@case(
    id="M-06",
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

> **注意**：调用撤回 `client.recall(task_id, operator_id=..., reason=...)` 时，服务端 DTO 字段名为 `reason`（不是 `opinion`），且必须传非 0 `X-Operator-Id`。

---

## 五、模板：新增 L1 恢复测试 & L2 复合 HTTP 测试

### 5.1 L1 模拟重启恢复测试要点

1. 执行到关键中间态（如嵌套 Fork-Join 半途、未收敛 Join、异步子流程已派发但未完成）。
2. 从内存 ChangeSet 提取 DB 基线 + 未落库 WAL 覆盖层。
3. 构造全新 `DefaultWorkflowKernel` 实例并调用 `RecoveryOrchestrator`（及 `seedForkGroup` / `seedForkGroupMeta` / `seedJoinArrival`）。
4. 继续推进剩余命令，断言最终结果与未宕机一致、无重复合并、不丢配额、不死锁。

### 5.2 L2 `ComprehensiveApiEndToEndTest` 复合场景要点

- 复用类内已有辅助方法：`registerDef`、`startViaHttp`、`approveTask`、`pendingTasksOfNode`、`getGraphPreview`、`getSubProcesses`、`drainSubProcessEvents`、`flushAndWait`。
- 若包含**子流程完成回调**，在子流程末节点审批后调用 `drainSubProcessEvents()` 模拟事件派发。
- 所有 `assert` 附带中文上下文信息，方便排查失败原因。

---

## 六、高性能与并发编写规范

- **定义缓存**：一律通过 `defs.ensure(key, name, builder)` 部署，避免每个用例重复部署拖慢执行。
- **自适应轮询**：使用 `client.await_until` / `await_status` / `await_pending_tasks`（30ms 起步、1.5x 退避、上限 400ms），比固定 `sleep(1)` 快一个数量级且不压垮后端。
- **Keep-Alive 连接池**：`WorkflowClient` 为每线程独立复用 HTTP 长连接，支持 `--workers N` 安全并发；切勿在用例里自行 `import requests` 创建短连接。
- **无状态与隔离**：用例之间不得共享实例 ID 或修改全局配置；所有 `commandId`/`businessKey` 使用 `client.new_command_id()` / `client.new_business_key()`。
- **报告留档**：CI 或验收执行时加 `--report-json perf/results/suite.json --report-md perf/results/suite.md`（`perf/results/` 已 gitignore）。

---

## 七、常用命令速查

```bash
# 查看全部已注册 Python 用例（不依赖服务启动）
python3 scripts/run_suite.py --list

# 仅跑复合场景，4 并发 + 输出 Markdown 报告
python3 scripts/run_suite.py --group M --workers 4 --report-md perf/results/m.md

# 按标签 / 单用例 / 排除慢用例 / 指定租户
python3 scripts/run_suite.py --tag recall,composite --exclude-slow
python3 scripts/run_suite.py --case M-01,M-02 --tenant-id t-demo

# 校验新增 Python 文件语法与框架自测（离线）
python3 -m py_compile scripts/test_suite/cases/*.py
python3 -m unittest discover -s scripts/test_suite/tests -v

# Java L1 + L2 离线回归与构建
mvn -o test -Dtest=ComprehensiveApiEndToEndTest
mvn -o test
mvn -o package -DskipTests
```
