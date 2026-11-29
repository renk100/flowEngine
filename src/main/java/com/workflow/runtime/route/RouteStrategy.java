/** 模块说明：定义路由策略接口——"一个节点的一步流向决策"的统一抽象。 */
package com.workflow.runtime.route;

/**
 * 路由策略：把一个节点的流出线决策封装成可插拔的策略对象。
 *
 * <p>为什么要用策略而非散落的 if/else：每个节点除了 END 外都有流出线，其"下一步去哪"
 * 由节点类型（start/审批/排他/包容/并行/汇聚）或自定义业务规则决定。把这些决策收拢进
 * 策略类后——</p>
 * <ul>
 *   <li>逻辑更内聚：每个策略只负责一种流向规则，便于阅读与单测；</li>
 *   <li>天然可插拔：新增节点类型或自定义路由 = 新增一个 {@link RouteStrategy} 实现并注册，
 *       不改动 Kernel 与既有策略；</li>
 *   <li>前端可映射：设计器可视化配置后生成"策略名 + 出线参数"，运行时经注册表解析到策略类。</li>
 * </ul>
 *
 * <p>约束：策略应为无状态、纯函数的决策器——只读 {@link RouteContext}，返回 {@link RouteDecision}，
 * 不持有跨调用可变状态（保证编译制品不可变、跨定义共享安全）。</p>
 */
@FunctionalInterface
public interface RouteStrategy {

    /** 方法说明：按当前上下文做一次流向决策，返回本节点下一步要走的目标与信号语义。 */
    RouteDecision resolve(RouteContext ctx);
}
