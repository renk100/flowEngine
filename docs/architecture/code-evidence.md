# 代码证据与索引

| 领域 | 入口 |
| --- | --- |
| HTTP / 应用服务 | `api/controller`（含 `MyWorkspaceController`、`FormDefinitionController`、`TaskFormController`）、`instance/WorkflowInstanceService` |
| 定义 / 升级 | `definition/compiler/JsonDefinitionCompiler`、`definition/compiler/VariableUsageAnalyzer`、`definition/model/CompiledDefinition`、`definition/upgrade/*` |
| 表单建模与提交 | `form/FormDefinitionService`、`form/FormDataService`、`form/FormSubmissionCoordinator`、`form/FormPayloadEvaluator` |
| 路由 | `resolver/DefaultCommandResolver`、`resolver/AsyncRouteIndex` |
| Worker / 内核 | `runtime/worker/SerialShardExecutor`、`runtime/kernel/DefaultWorkflowKernel` |
| 节点语义 | `runtime/node/*`、`runtime/node/DefinitionScopedNodeExecutorRouter` |
| 缓存 | `runtime/cache/*`、`runtime/state/*` |
| WAL / 异步提交 | `wal/*`、`writebuffer/AsyncPipelineCommitter` |
| 写库 | `writebuffer/*`、`persistence/*` |
| 恢复 | `recovery/RecoveryOrchestrator` |
| 事件 | `event/*` |
| 集群归属 | `runtime/ownership/*`、`identity/*` |

阅读每个模块时应同时看对应测试，尤其是状态机、网关、子流程、会签、WAL 与恢复测试；它们定义了不能因性能优化被破坏的行为边界。
