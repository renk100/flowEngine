# 文档索引

本目录按“架构、运维、测试、AI 上下文”归类。根目录 [README.md](../README.md) 仅保留项目入口和常用命令；完整技术说明在这里维护，避免双份文档漂移。

## 架构

- [当前架构与请求链路](architecture/README.md)：新人导读、运行时模型、WAL、并发与恢复。
- [架构总览](architecture/overview.md)：已实现模块职责。
- [业务流程](architecture/business-flows.md)：发布、启动、审批等执行顺序。
- [运行时与一致性](architecture/runtime-and-consistency.md)：ChangeSet、持久化、恢复边界。
- [代码证据索引](architecture/code-evidence.md)：模块到代码入口的映射。
- [目标架构](architecture/target-architecture.md)：长期演进方向与当前实现边界。

## 运维

- [多节点部署](operations/multi-node-deployment.md)
- [生产运行手册](operations/production-runbook.md)
- [生产验收门禁](operations/production-acceptance.md)

## 测试与性能

- [测试体系总控入口（固定约定 × 随需求演进）](testing/README.md)：**推荐首选入口**，定义固定约定层与演进层边界及「需求迭代测试联动契约」。
- [测试固定约定、契约与扩展规范](testing/extending-tests.md)：**固定约定层**，统一 L1–L4 分层、编号标签、有效组合筛选原则、17 项错误码、五项不变量与编写模板。
- [统一测试计划与用例编号矩阵](testing/test-plan.md)：**随需求演进层**，维护全量 `U~Z/P` 用例矩阵、交互排查矩阵与执行基线。
- [L1–L4 全景测试与功能叠加手册](testing/comprehensive-test-playbook.md)：**随需求演进层**，维护 L1–L4 全量资产清单、21 类复杂功能叠加规范（`C-01`~`C-21`，持续追加）与覆盖缺口路线图。
- [性能与故障恢复验收](testing/performance.md)：固定性能口径（§1–§2、§8–§9）与按日期演进的 A/B 实测记录。
- [接口/功能/压力脚本](../scripts/README.md)：插件化真实 HTTP 套件 `run_suite.py` 及压测工具。
- [隔离性能基准工程](../perf/README.md)：可清库的基准和流程形状测试。

## AI 与维护上下文

- [AI Context 索引](ai-context/INDEX.md)：长期有效的业务规则、状态机、并发和事务边界。
- [开始节点退回演练](learning/start-direct-walkthrough.html)：交互式学习材料。
- 用户端个人工作台入口：`src/main/resources/static/portal.html`（`/api/v1/my/**`，与管理台 `index.html` 分离，支持待办/已办/我发起的、独立已读/未读及预留抄送）。
