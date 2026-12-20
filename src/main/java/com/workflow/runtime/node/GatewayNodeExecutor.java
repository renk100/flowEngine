/** 模块说明：定义网关节点执行器 (GatewayNodeExecutor)，流向决策委托给可插拔的路由策略。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.model.ForkGroupInfo;
import com.workflow.runtime.route.RouteContext;
import com.workflow.runtime.route.RouteDecision;
import com.workflow.runtime.route.RouteSignals;
import com.workflow.runtime.route.RouteStrategy;
import com.workflow.runtime.route.RouteStrategyResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * 网关节点执行器，支持 Parallel、Exclusive、Inclusive、Join 四种流向。
 *
 * <p>本类已<strong>策略化</strong>：不再自己写流向 if/else，而是把决策委托给
 * {@link RouteStrategy}（由 {@link RouteStrategyResolver} 按节点类型或定义级策略名解析），
 * 返回的 {@link RouteDecision} 经 {@link RouteSignals} 翻译为 {@link KernelSignal}。</p>
 *
 * <p>共享执行器优先从 {@link NodeExecutionCommand#compiledDefinition()} 读取当前实例绑定的
 * {@link RouteTable} 与汇聚依赖；编译制品不可变，因而同一个 GatewayNodeExecutor 可安全服务
 * 多个定义和版本。</p>
 */
public class GatewayNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(GatewayNodeExecutor.class);

    /** 路由策略注册表：按节点类型/策略名解析流向策略；空构造器用默认内置策略。 */
    private final RouteStrategyResolver strategyResolver;

    /** 方法说明：创建使用默认内置策略的网关运行时。 */
    public GatewayNodeExecutor() {
        this(new RouteStrategyResolver());
    }

    /** 方法说明：注入自定义策略注册表，创建网关运行时（支持定义级自定义路由策略）。 */
    public GatewayNodeExecutor(RouteStrategyResolver strategyResolver) {
        this.strategyResolver = strategyResolver == null ? new RouteStrategyResolver() : strategyResolver;
    }

    /** 方法说明：执行网关节点，把流向决策交给路由策略并转成调度信号。
     *  核心逻辑：
     *  - 网关不执行业务逻辑、不建任务，只做"路由决策"：解析策略 → 求值 → 翻译成信号；
     *  - JOIN 优先：命中汇聚依赖即声明汇聚；其余按节点类型/自定义策略名分派；
     *  - 所有配置（RouteTable / joinDependencies）从命令携带的编译制品读取，共享实例安全。 */
    @Override
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        String nodeKey = command.token().currentNodeKey();
        GatewayConfiguration configuration = configurationFor(command);
        // ① 空 ChangeSet：网关只决策不落业务变更。
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(command.nodeState().getInstanceId());
        cs.setNodeId(command.nodeState().getNodeId());

        // ② 解析当前节点定义（跨版本安全：从命令上下文解析）。
        ExecutionGraphNode nodeDef = nodeFromCommand(command, nodeKey);
        NodeType nodeType = nodeDef == null ? null : nodeDef.nodeType();

        // ③ JOIN 优先：命中 JoinDependency（编译期标记的汇聚节点）→ 声明汇聚（requiredCount 取依赖提示）。
        if (nodeType == NodeType.JOIN_GATEWAY || isJoinNode(nodeKey, configuration)) {
            int required = requiredJoinCount(nodeKey, configuration);
            RouteDecision decision = RouteDecision.join(nodeKey, nodeDef == null ? 0 : nodeDef.defaultChainDepth(), required);
            return new NodeExecutionResult(cs, RouteSignals.toSignals(decision, null));
        }

        // ④ 解析流向策略：优先定义级自定义策略名，否则按节点类型回退内置默认。
        RouteStrategy strategy = nodeDef == null ? null
                : (nodeDef.routeStrategy() != null && !nodeDef.routeStrategy().isBlank()
                        ? strategyResolver.byName(nodeDef.routeStrategy())
                        : strategyResolver.byNodeType(nodeType));
        if (strategy == null) {
            // 兜底：无匹配策略或节点类型未知 → NONE（fail-open 原地停留，避免运行时崩溃）。
            log.warn("GatewayNode 无匹配流向策略 nodeKey={} nodeType={}", nodeKey, nodeType);
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        }

        // ⑤ 构建只读路由上下文（变量帧、路由表、汇聚模式等），交给策略求值。
        ForkGroupInfo.JoinMode joinMode = joinMode(nodeKey, configuration);
        RouteContext ctx = new RouteContext(
                command.nodeState().getInstanceId(),
                nodeKey,
                nodeDef,
                command.variables(),
                configuration.routeTable(),
                null,                       // fork 组由 Kernel 在 fork 时集中登记，此处未知
                joinMode,
                requiredJoinCount(nodeKey, configuration),
                command.overrides().gatewayDesignations());
        RouteDecision decision = strategy.resolve(ctx);
        log.debug("GatewayNode 策略决策 nodeKey={} nodeType={} decision={} targets={}",
                nodeKey, nodeType, decision.kind(), decision.targets());
        // ⑥ 翻译为 KernelSignal（MOVE/FORK/JOIN/NONE），由 Kernel 推进 Token。
        return new NodeExecutionResult(cs, RouteSignals.toSignals(decision, null));
    }

    /** 方法说明：优先取得本命令绑定定义的不可变网关配置，避免多个定义共用构造器状态。 */
    private GatewayConfiguration configurationFor(NodeExecutionCommand command) {
        CompiledDefinition definition = command.compiledDefinition();
        return new GatewayConfiguration(definition != null ? definition.routeTable() : RouteTable.empty(),
                definition != null ? definition.joinDependencies() : Map.of(),
                command.nodeDefinitionProvider());
    }

    /** 方法说明：从命令上下文解析当前图节点定义（定义提供者优先，回退编译图查询）。 */
    private ExecutionGraphNode nodeFromCommand(NodeExecutionCommand command, String nodeKey) {
        NodeDefinitionProvider provider = command.nodeDefinitionProvider();
        if (provider != null) {
            return provider.resolve(nodeKey);
        }
        CompiledDefinition definition = command.compiledDefinition();
        return definition == null || definition.graph() == null ? null : definition.graph().node(nodeKey).orElse(null);
    }

    /** 方法说明：是否汇聚节点（命中 JoinDependency 且 requiredCount>0）。 */
    private boolean isJoinNode(String key, GatewayConfiguration configuration) {
        JoinDependency d = configuration.joinDependencies().get(key);
        return d != null && d.requiredCount() > 0;
    }

    /** 方法说明：取汇聚节点需到达数（依赖表提示，真实收敛由 Kernel 按 fork 组动态判定）。 */
    private int requiredJoinCount(String key, GatewayConfiguration configuration) {
        JoinDependency d = configuration.joinDependencies().get(key);
        return d != null ? Math.max(d.requiredCount(), 1) : 1;
    }

    /** 方法说明：取汇聚节点的汇聚模式（wait_all/drop_terminated），缺失默认 WAIT_ALL。 */
    private ForkGroupInfo.JoinMode joinMode(String key, GatewayConfiguration configuration) {
        JoinDependency d = configuration.joinDependencies().get(key);
        return d != null && d.joinMode() != null ? d.joinMode() : ForkGroupInfo.JoinMode.WAIT_ALL;
    }

    /** 定义级只读配置快照；命令携带时取当前定义，否则复用兼容构造器配置。 */
    private record GatewayConfiguration(
            RouteTable routeTable,
            Map<String, JoinDependency> joinDependencies,
            NodeDefinitionProvider provider) {
    }
}
