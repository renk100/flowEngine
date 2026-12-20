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

- [统一测试计划](testing/test-plan.md)：四层金字塔、统一编号、复合叠加与恢复验收矩阵（v2.0）。
- [测试扩展指南](testing/extending-tests.md)：人/AI 新增 L1/L2/L3 用例的模板、编号规范与性能约定。
- [性能与故障恢复验收](testing/performance.md)：口径、结果与复测要求。
- [接口/功能/压力脚本](../scripts/README.md)：插件化真实 HTTP 套件 `run_suite.py` 及压测工具。
- [隔离性能基准工程](../perf/README.md)：可清库的基准和流程形状测试。

## AI 与维护上下文

- [AI Context 索引](ai-context/INDEX.md)：长期有效的业务规则、状态机、并发和事务边界。
- [开始节点退回演练](learning/start-direct-walkthrough.html)：交互式学习材料。
