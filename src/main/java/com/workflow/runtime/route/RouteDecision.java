/** 模块说明：定义路由策略的决策结果——描述"这个节点下一步该往哪些目标走、走哪种语义"。 */
package com.workflow.runtime.route;

import java.util.List;

/**
 * 路由决策结果：一个节点的流出线决策，由策略（{@link RouteStrategy}）在运行时给出。
 *
 * <p>核心思想：把"节点怎么找流向"从散落的 if/else（如 {@code GatewayNodeExecutor.handleXxx}、
 * {@code RouteTableReader} 的多个分支方法）收拢成可插拔的策略对象。前端在设计流程时按节点
 * 生成策略名 + 出线参数，运行时由策略统一给出 targets，逻辑更内聚、可扩展、可测。</p>
 *
 * @param kind        决策类型（MOVE/FORK/JOIN/NONE），决定翻译成哪种 KernelSignal。
 * @param targets     目标节点 key 列表。MOVE=单目标；FORK=多目标（并行分支）；JOIN=汇聚节点；NONE=空。
 * @param chainDepth  自动流转深度：FORK/MOVE 时表示这条链还能连续走几步（防失控链路）。
 * @param joinRequiredCount JOIN 场景下需等待的分支数（网关 fork 组的动态 count 往往更权威，
 *                    此处仅作策略侧提示，实际由 Kernel 按 fork 组反查）。
 * @param joinCounted 是否参与 join 汇聚登记。true=网关 fork（等 join，用 targets.size() 作
 *                    expectedJoinCount）；false=普通扇出/多实例（不登记 join，下游 join 直接穿过）。
 */
public record RouteDecision(
        RouteDecisionKind kind,
        List<String> targets,
        int chainDepth,
        int joinRequiredCount,
        boolean joinCounted) {

    /** 方法说明：复制目标列表并做基本校验，保证决策不可变。 */
    public RouteDecision {
        targets = List.copyOf(targets == null ? List.of() : targets);
        if (chainDepth < 0) {
            throw new IllegalArgumentException("chainDepth cannot be negative");
        }
        if (kind == RouteDecisionKind.MOVE && targets.size() != 1) {
            throw new IllegalArgumentException("MOVE decision requires exactly one target: " + targets);
        }
        if (kind == RouteDecisionKind.FORK && targets.isEmpty()) {
            throw new IllegalArgumentException("FORK decision requires at least one target");
        }
        if (joinRequiredCount < 0) {
            throw new IllegalArgumentException("joinRequiredCount cannot be negative");
        }
    }

    /** 方法说明：创建单目标 MOVE 决策。 */
    public static RouteDecision move(String target, int chainDepth) {
        return new RouteDecision(RouteDecisionKind.MOVE, List.of(target), chainDepth, 0, false);
    }

    /** 方法说明：创建多目标 FORK 决策（每个目标一个并行分支）。
     *  {@code joinCounted=false} 表示普通扇出（start/审批 PASS 多线），不登记 join 汇聚。 */
    public static RouteDecision fork(List<String> targets, int chainDepth) {
        return new RouteDecision(RouteDecisionKind.FORK, targets, chainDepth, 0, false);
    }

    /** 方法说明：创建<strong>网关类</strong>多目标 FORK 决策（并行/包容网关）。
     *  {@code joinCounted=true}：调用方用 targets.size() 作 expectedJoinCount 登记 fork 组，
     *  下游 join 按实际并行分支数动态汇聚（这是包容网关死锁修复的基础）。 */
    public static RouteDecision forkGateway(List<String> targets, int chainDepth) {
        return new RouteDecision(RouteDecisionKind.FORK, targets, chainDepth, 0, true);
    }

    /** 方法说明：创建 JOIN 汇聚决策。 */
    public static RouteDecision join(String joinNodeKey, int chainDepth, int requiredCount) {
        return new RouteDecision(RouteDecisionKind.JOIN, List.of(joinNodeKey), chainDepth, requiredCount, false);
    }

    /** 方法说明：创建无调度语义的 NONE 决策（Token 原地停留）。 */
    public static RouteDecision none() {
        return new RouteDecision(RouteDecisionKind.NONE, List.of(), 0, 0, false);
    }

    /** 方法说明：第一个目标节点 key（MOVE/JOIN 场景常用）。 */
    public String firstTarget() {
        return targets.isEmpty() ? null : targets.getFirst();
    }
}
