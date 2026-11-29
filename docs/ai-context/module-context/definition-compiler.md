# 模块上下文：流程定义与编译校验 (Definition & Compiler)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.definition`  
> **适用审查**: 流程定义 DSL、编译流水线、图优化、注册中心变更  

---

## 1. 核心定位与设计哲学

流程定义模块负责将外部提交的 JSON DSL 转换为高性能、类型安全且内存不可变的运行时蓝图 `CompiledDefinition`。

**核心哲学**: **部署期快速失败 (Fail-Fast at Deploy Time)**。  
所有图拓扑缺陷（死循环、不可达节点、歧义网关分支、悬空连线、缺少必要属性）必须在发布期由编译器拒绝并报错，绝不允许带着有缺陷的定义上线并在运行时由内核去“猜测”意图。

---

## 2. 编译流水线 (Compiler Pipeline)

编译入口位于 `JsonDefinitionCompiler.compileArtifacts`，严格由三个独立阶段组成：

```
[原始 JSON DSL]
       │
       ▼
1. 规范化阶段 (NormalizeStage)
       │ AST 校验、注入系统默认值（如默认链深 chainDepth=8, loopGuard=0）
       ▼
2. 语义检查阶段 (SemanticCheckStage)
       │ 类型合法性、节点连线引用完整性、可达性、环路与自环防护检查
       ▼
3. 图优化阶段 (GraphOptimizeStage)
       │ 构建不可变 ExecutionGraph, RouteTable, JoinDependency, CapabilityTable
       ▼
[不可变 CompiledDefinition 快照]
```

---

## 3. 部署期必须拒绝的编译硬约束

审查涉及 `definition/compiler` 的代码时，必须确保以下校验规则未被削弱：

1. **未知类型与悬空引用**:
   - 引用了未在 `NodeType` 中定义的节点类型；
   - 连线（Edge）的目标节点在定义中不存在。
2. **正常通过无出线 (Dangling PASS)**:
   - 节点类型在签核成功后没有配置任何有效出线，且未开启 `allowImplicitPassEnd=true`。
3. **无防护环路与自环 (Loop Guard)**:
   - 节点存在指向自身的连线，或拓扑存在循环回路，但未显式配置 `loopGuard` 正整数上限。
4. **非排他网关的无条件线歧义**:
   - 在非排他网关（如并行网关、包容网关）中配置多条无条件连线导致流向歧义。
5. **节点必填配置缺失**:
   - 审批节点缺少 `signStrategy`；
   - 超时配置缺少 `timeout.action`；
   - 子流程节点缺少 `subProcessKey`。

---

## 4. 关键产出物与不可变性

| 制品对象 | 职责说明 | 线程安全与不可变约束 |
|---|---|---|
| `CompiledDefinition` | 整体定义包装根对象 | 全字段 `record` 或 `final`，对外仅暴露只读查询 |
| `ExecutionGraph` | 预计算的节点元数据（处理人、超时、链深、能力） | 内部集合使用 `Map.copyOf()` 冻结 |
| `RouteTable` | 节点到出线列表的预构建路由表 | 内部连线集合不可变，避免运行期动态改写 |
| `JoinDependency` | 静态汇聚依赖描述（入边数等基础信息） | 供汇聚决策参考，运行时配合动态 ForkGroup 使用 |
| `CapabilityTable` | 节点操作能力表（声明允许执行的 ActionType） | 限制节点接受的操作范围（如是否允许加签/转办） |

---

## 5. 注册中心与版本隔离

- `InMemoryProcessDefinitionRegistry` 使用复合主键 `(processDefId, version)` 进行定义索引；
- 运行中的每个 `ExecutionToken` 均持有启动时绑定的 `definitionVersion`；
- 发布新版本流程定义绝对不得覆盖或修改已存在的旧版本定义快照，确保老实例始终在一致的历史蓝图下运行。
