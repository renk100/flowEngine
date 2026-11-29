# 业务流程与执行顺序

![启动与审批业务链路](diagrams/02-business-flow.svg)

## 发布定义

`JsonDefinitionCompiler` 对 JSON/DSL 依次执行规范化、语义校验和图优化，产出含执行图、网关跳转表、汇聚依赖和节点配置的不可变 `CompiledDefinition`。不合法定义必须在发布时失败，不交给运行时猜测处理。

## 启动流程

新实例没有历史命令竞争。启用 `workflow.async-start-bypass-worker=true` 后，服务层完成校验、定义加载和幂等检查即可直入内核，减少一次 worker 排队与线程切换。此优化不跳过 WAL、ChangeSet、WriteBuffer、MySQL 或恢复链路；关闭开关即可回退常规 resolver → worker 路径。

## 审批流程

审批针对已有实例，必须经 `DefaultCommandResolver` 和 `SerialShardExecutor`。同实例的审批、变量写入和网关到达可能并发到达，FIFO shard 是任务、变量和流程状态一致性的边界。内核执行后生成 ChangeSet，而不是让节点逻辑自行散发数据库写入。

## 节点路由

![定义到节点执行器](diagrams/04-definition-runtime.svg)

`DefinitionScopedNodeExecutorRouter` 用固定 `NodeType → NodeExecutor` 映射复用执行器对象。网关、子流程和会签所需的跳转表或配置，从当前 `NodeExecutionCommand` 携带的定义读取，因此不会混用不同流程/版本的数据。
