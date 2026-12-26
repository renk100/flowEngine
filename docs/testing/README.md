# flowEngine 测试体系总控入口（固定约定 × 随需求演进）

> 本目录将测试文档严格划分为**「固定约定层」**（规范、契约、错误码、不变量、编写模板，极少变动）与**「随需求演进层」**（基础用例矩阵、复杂功能叠加组合库、L1–L4 资产清单、实测基线，随每次需求/功能迭代增量维护），避免多份文档重复定义与版本漂移。
>
> 仓库总开发规范见 [`../../AGENTS.md`](../../AGENTS.md)；文档总索引见 [`../README.md`](../README.md)。

---

## 一、文档分层与唯一事实源（Single Source of Truth）

| 层级 | 文档 / 目录 | 唯一职责 | 变更频率 |
|---|---|---|---|
| **固定约定层** | [`README.md`](README.md)（本文件） | 测试目录总入口、分层边界、**需求迭代测试联动契约**与速查命令 | 极低（仅架构级调整） |
| **固定约定层** | [`extending-tests.md`](extending-tests.md) | L1–L4 放置决策、`<GROUP>-<NN>` 编号与标签注册表、**有效组合筛选原则**、请求头/幂等约定、**17 项标准错误码**、**五项后置校验不变量**、L1/L2/L3 与 `C-NN` 编写模板 | 低（仅新增错误码/测试组/契约时更新） |
| **固定约定层** | [`performance.md`](performance.md)（§1–§2、§8–§9） | 性能分层结论等级、ACK 边界、真批量验证规则与故障恢复验收标准 | 低 |
| **随需求演进层** | [`test-plan.md`](test-plan.md) | **全量基础用例编号矩阵**（`U/I/A/B/C/S/X/E/T/R/D/F/G/Q/M/W/Z/P`）、代码依据表、复合特性交互排查矩阵与执行基线 | **每次新增/修改功能同步更新** |
| **随需求演进层** | [`comprehensive-test-playbook.md`](comprehensive-test-playbook.md) | **复杂功能叠加组合规范库（`C-01` ~ `C-21`，持续追加 `C-22+`）**、L1–L4 全量脚本/测试类全景地图与自动化缺口路线图 | **每次新增/修改功能同步追加/修订** |
| **随需求演进层** | [`performance.md`](performance.md)（§3–§7、§10+ 及按日期追加的实测记录） | 配置快照、A/B 压测结果、热点归因与待治理瓶颈 | 每次性能压测/调优后追加 |
| **自动化实现层** | `src/test/java/com/workflow/`（L1/L2）<br>`scripts/test_suite/cases/*.py`（L3）<br>`scripts/*_pressure_test.py` & `perf/`（L4） | 可执行的单元测试、MockMvc 复合回归、插件化真实 HTTP 端到端套件与压测脚本（详见 [`../../scripts/README.md`](../../scripts/README.md) 与 [`../../perf/README.md`](../../perf/README.md)） | **随需求与缺陷修复同步提交** |

---

## 二、需求迭代测试联动契约（Feature-to-Test Evolution Contract）

后续任何开发者或 AI Agent 在**新增需求、新增功能、修改状态机/路由/权限/表单/SQL 行为**时，必须按以下 **5 步闭环**同步更新演进层文档与自动化代码（**禁止**把静态规范重新复制进演进文档）：

1. **判定测试分层与交互叠加面**
   - 对照 [`extending-tests.md`](extending-tests.md) 确定需覆盖的层级（L1 / L2 / L3 / L4）；
   - 对照 [`test-plan.md`](test-plan.md) 第三节「复合特性交互排查矩阵」与 [`../../AGENTS.md`](../../AGENTS.md) 第二节，列出当前需求会交互的所有相邻特性（网关/审批/委托/退回/指派/子流程/表单/租户/总览统计）。
2. **更新基础用例矩阵（`test-plan.md`）**
   - 在对应分组（如 `G` / `M` / `W` / `Z`）顺延分配新编号，补充场景、代码依据、预期与层级；若引入新 Controller/Service，同步补入「测试依据」表。
3. **追加高价值叠加组合场景（`comprehensive-test-playbook.md`）**
   - 遵循 [`extending-tests.md`](extending-tests.md) 的**有效组合筛选原则**（只收录真实业务可达、状态机有意义的组合，剔除终态后乱点等无意义噪音）；
   - 按 `C-NN` 模板在 `comprehensive-test-playbook.md` 追加新叠加场景（前置准备 → 执行步骤与核心预期 → 后置校验 → 测试要点/陷阱），或修订受影响的既有 `C-NN` 场景与覆盖缺口表。
4. **落地 L1 / L2 / L3 自动化代码**
   - **L1**：纯逻辑、编译/FEEL、Mapper 动态 SQL（`DynamicSqlSyntaxTest`）与 `RecoveryOrchestrator` 模拟宕机恢复；
   - **L2**：进程内 MockMvc 全 HTTP 复合回归（`ComprehensiveApiEndToEndTest` / `PortalFormAndUpgradeCompositeTest`）；
   - **L3**：在 `scripts/test_suite/cases/*.py` 零侵入追加 `@case`（自动发现，无需改 runner），严格校验精确错误码与五项后置不变量。
5. **运行回归并如实记录基线**
   - 必跑 L1/L2 离线全量与前端/Python 静态校验；涉及核心链路或已启动 `8080` 时补跑 L3/L4；
   - 仅当测试规模、基线结论或性能指标发生实质变化时，在 `test-plan.md` 第六节或 `performance.md` 末尾按日期追加记录（外部环境未启动时如实标注，绝不虚报）。

---

## 三、人 / AI 快速执行命令速查

```bash
# 1. 任何代码改动后必跑（L1 + L2 离线全量与打包）
mvn -o test
mvn -o package -DskipTests

# 2. 仅跑 L2 核心复合 HTTP 回归（秒级）
mvn -o test -Dtest=ComprehensiveApiEndToEndTest,PortalFormAndUpgradeCompositeTest

# 3. 修改 Mapper / SQL 后必跑
mvn -o test -Dtest=DynamicSqlSyntaxTest,MapperAnnotationContractTest

# 4. 修改前端 JS 后必跑
node --check src/main/resources/static/js/*.js

# 5. 离线检查 L3 Python 套件语法、自测与已注册用例清单
python3 -m py_compile scripts/test_suite/*.py scripts/test_suite/cases/*.py
python3 -m unittest discover -s scripts/test_suite/tests -v
python3 scripts/run_suite.py --list

# 6. 运行 L3 真实 HTTP 复合套件（需 8080 与 MariaDB 已启动）
python3 scripts/run_suite.py --group M,G,Z,W --workers 4 --tenant-id legacy --report-md perf/results/suite.md
python3 scripts/api_functional_test.py --base-url http://127.0.0.1:8080

# 7. L4 性能与稳态回归（需 8080 已启动）
python3 scripts/full_api_stress_test.py --base http://127.0.0.1:8080
python3 scripts/sustained_pressure_test.py --mode approve --duration-s 60 --concurrency 32
```
