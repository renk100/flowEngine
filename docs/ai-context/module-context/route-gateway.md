# 模块上下文：网关与路由策略 (Gateways & Route Strategies)

> **知识状态**: `APPROVED`  
> **所属模块**: `com.workflow.runtime.route`, `com.workflow.runtime.node`  
> **适用审查**: 网关节点流向、出线条件计算、多路分支与汇聚、自定义路由策略  

---

## 1. 核心定位与策略抽象

为了避免在 `GatewayNodeExecutor` 中充斥繁琐的 `if-else` 分支并支持业务灵活扩展出线规则，系统将“出线流向决策”抽象为独立的策略接口：

```java
public interface RouteStrategy {
    RouteDecision resolve(RouteContext context);
}
```

- **纯函数契约**: 策略只读入不可变的 `RouteContext`（包含当前节点定义、出线列表与流程变量快照），返回结构化的 `RouteDecision`（流向类型、目标节点列表、链深、`joinCounted` 标记）；
- **绝对无状态**: 策略实现类严禁持有跨请求成员变量，确保在跨定义和并发共享时绝对线程安全。

---

## 2. 内置标准路由策略行为

| 策略类名 | 适用节点 / 场景 | 流向与出线决策规则 | `joinCounted` 标记 |
|---|---|---|---|
| `StartRouteStrategy` | START 节点 | Union 机制：命中条件的连线 + 全部无条件连线去重；单目标输出 `MOVE`，多目标输出 `FORK` | `false` (普通扇出，下游 Join 直接穿透不等待) |
| `ParallelRouteStrategy` | 并行网关 (Fork) | 无条件激活**全部**出线分支；强制输出 `FORK` | `true` (网关级 Fork，登记真实分支数用于汇聚) |
| `ExclusiveRouteStrategy`| 排他/条件网关 (XOR)| 按连线顺序评估条件，激活**首个命中**的条件分支；若均未命中则走默认无条件分支；均无则输出 `NONE` | `false` (单线流转，输出 `MOVE`) |
| `InclusiveRouteStrategy`| 包容网关 (OR) | 评估所有条件连线：命中多条则输出 `FORK`；仅命中一条输出 `MOVE`；若均未命中则回退全部出线 | `true` (实际命中的分支数登记至 Fork 组) |
| `JoinRouteStrategy` | 汇聚网关 (Join) | 声明汇聚意图（输出 `JOIN`）；具体汇聚是否通过由内核结合父 Token 的 `ForkGroup` 动态裁决 | 视汇聚结果而定 |

---

## 3. `joinCounted` 标记的核心作用

这是理解并行汇聚的关键设计点：
- 只有经过**网关类 Fork**（`ParallelRouteStrategy`、`InclusiveRouteStrategy`）派生的分支，其 `joinCounted` 才为 `true`，内核会将这批分支的实际数量登记在 `ForkGroup` 中；
- 普通的节点多路出线（如 START 扇出或审批节点 PASS 多线配置），其 `joinCounted` 为 `false`；
- 当分支到达下游 Join 节点时，若发现未登记 Fork 组（即 `joinCounted=false`），**Join 节点直接穿透放行（requiredCount=1），绝对不会引发误等待卡死**。

---

## 4. 路由策略开发与审查约束

1. **禁止在策略内部访问数据库**: 变量均已在 `RouteContext.variables()` 中预加载，严禁策略内部发起外部 I/O；
2. **禁止依赖运行期不确定因子**: 连线条件表达式计算必须确定；相同变量输入必须始终得到完全一致的流向结果；
3. **扩展规范**: 新增自定义路由策略只需实现 `RouteStrategy` 并在 `RouteStrategyResolver` 中注册，严禁为了扩展出线规则而直接修改 `GatewayNodeExecutor` 或 `DefaultWorkflowKernel`。
