/** 模块说明：定义路由策略求值所需的运行时上下文——策略"只读"地读取它做流向决策。 */
package com.workflow.runtime.route;

import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.model.ForkGroupInfo;

import java.util.List;
import java.util.Map;

/**
 * 路由求值上下文：策略（{@link RouteStrategy}）做流向决策时读取的"事实快照"。
 *
 * <p>设计意图：策略应当是<strong>无状态、纯函数式</strong>的决策器——只依赖传入的上下文
 * 返回 {@link RouteDecision}，不持有跨调用的可变状态，从而保证编译制品不可变、
 * 多定义/多版本共享安全（与共享 NodeExecutor 的设计一致）。</p>
 *
 * <p>每条流出线的数据（target/trigger/condition）与条件表达式由 {@link RouteTable} 承载，
 * 运行时变量由 {@code variables} 承载；fork 组（动态 count）与 join 模式在网关/汇聚场景
 * 使用。所有字段均为只读快照。</p>
 *
 * @param instanceId           流程实例 ID（跨实例隔离 joinKey 等）。
 * @param nodeKey              当前节点 key（策略针对该节点找流向）。
 * @param nodeDef              当前节点的编译定义（签核策略、处理人、链深等）。
 * @param variables            运行时流程变量帧（条件表达式求值用，已叠加本批次未落库改动）。
 * @param routeTable           路由决策表（nodeKey → 出线列表），策略据此选 targets。
 * @param forkGroup            网关 fork 组（动态汇聚 count），无网关 fork 时为 null。
 * @param joinMode             JOIN 节点汇聚模式（wait_all/drop_terminated），非汇聚场景为 null。
 * @param joinRequiredCount    JOIN 信号携带的兜底需到达数（来自 joinDependencies 静态 count；
 *                            真实收敛以 Kernel 按 fork 组动态反查为准，此处仅信号提示）。
 */
public record RouteContext(
        long instanceId,
        String nodeKey,
        ExecutionGraphNode nodeDef,
        Map<String, Object> variables,
        RouteTable routeTable,
        ForkGroupInfo forkGroup,
        ForkGroupInfo.JoinMode joinMode,
        int joinRequiredCount,
        Map<String, List<String>> gatewayDesignations) {

    /** 兼容 8 参构造函数：无网关分支动态指派。 */
    public RouteContext(
            long instanceId,
            String nodeKey,
            ExecutionGraphNode nodeDef,
            Map<String, Object> variables,
            RouteTable routeTable,
            ForkGroupInfo forkGroup,
            ForkGroupInfo.JoinMode joinMode,
            int joinRequiredCount) {
        this(instanceId, nodeKey, nodeDef, variables, routeTable, forkGroup, joinMode, joinRequiredCount, Map.of());
    }

    /** 方法说明：复制变量帧与网关指派映射，保证上下文不可变。 */
    public RouteContext {
        variables = variables == null ? Map.of() : Map.copyOf(variables);
        gatewayDesignations = gatewayDesignations == null ? Map.of() : Map.copyOf(gatewayDesignations);
        if (joinRequiredCount < 0) {
            throw new IllegalArgumentException("joinRequiredCount cannot be negative");
        }
    }

    /** 方法说明：节点默认自动流转深度（FORK/MOVE 传给 KernelSignal 用）。 */
    public int defaultChainDepth() {
        return nodeDef == null ? 0 : nodeDef.defaultChainDepth();
    }
}
