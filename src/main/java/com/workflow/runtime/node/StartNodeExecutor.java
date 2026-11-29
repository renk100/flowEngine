/** 模块说明：定义起始节点执行器 (StartNodeExecutor)。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.route.RouteContext;
import com.workflow.runtime.route.RouteDecision;
import com.workflow.runtime.route.RouteSignals;
import com.workflow.runtime.route.RouteStrategy;
import com.workflow.runtime.route.StartRouteStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.workflow.definition.model.RouteTable;



/**
 * 起始节点执行器。
 *
 * <p>流向决策已<strong>策略化</strong>：委托给 {@link StartRouteStrategy}（union 前缀：
 * 命中条件线 + 全部无条件线并行，1 条 MOVE / 多条 FORK / 无 NONE），决策结果经
 * {@link RouteSignals} 翻译为 {@link KernelSignal}，由 Kernel 推进 Token。</p>
 *
 * <p>起始节点不产生任务、不落业务变更，只负责把 Token 推向第一个真实节点。</p>
 */
public class StartNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(StartNodeExecutor.class);

    private final NodeDefinitionProvider nodeDefinitionProvider;
    private final RouteStrategy routeStrategy;

    /** 方法说明：注入节点定义提供者，组成起始节点执行器（使用默认 start 流向策略）。 */
    public StartNodeExecutor(NodeDefinitionProvider nodeDefinitionProvider) {
        if (nodeDefinitionProvider == null) {
            throw new IllegalArgumentException("nodeDefinitionProvider is required");
        }
        this.nodeDefinitionProvider = nodeDefinitionProvider;
        this.routeStrategy = new StartRouteStrategy();
    }

    /** 方法说明：注入节点定义提供者与自定义流向策略，创建支持自定义路由的起始节点执行器。 */
    public StartNodeExecutor(NodeDefinitionProvider nodeDefinitionProvider, RouteStrategy routeStrategy) {
        if (nodeDefinitionProvider == null) {
            throw new IllegalArgumentException("nodeDefinitionProvider is required");
        }
        this.nodeDefinitionProvider = nodeDefinitionProvider;
        this.routeStrategy = routeStrategy == null ? new StartRouteStrategy() : routeStrategy;
    }

    /** 方法说明：执行起始节点，把流向决策交给策略并转成调度信号。
     *  核心逻辑：start 不产生业务变更，只产出"下一步去哪"——由策略求值后翻译为 MOVE/FORK/NONE。 */
    @Override
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        String currentNodeKey = command.token().currentNodeKey();
        log.debug("StartNode 开始执行 nodeKey={} instanceId={}", currentNodeKey, command.nodeState().getInstanceId());

        // ① 空 ChangeSet 骨架：start 节点本身不产生业务变更，但调度/落库需要携带实例与节点标识
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(command.nodeState().getInstanceId());
        changeSet.setNodeId(command.nodeState().getNodeId());

        // ② 解析当前 start 节点的编译定义（命令携带的定义提供者优先，回退共享固定提供者）
        NodeDefinitionProvider provider = command.nodeDefinitionProvider() != null
                ? command.nodeDefinitionProvider() : nodeDefinitionProvider;
        ExecutionGraphNode nodeDef = provider.resolve(currentNodeKey);
        CompiledDefinition compiledDef = command.compiledDefinition();

        // ③ 构建只读路由上下文（变量帧 + 路由表），交给 start 流向策略做 union 扇出决策。
        RouteContext ctx = new RouteContext(
                command.nodeState().getInstanceId(),
                currentNodeKey,
                nodeDef,
                command.variables(),
                compiledDef == null ? RouteTable.empty() : compiledDef.routeTable(),
                null, null, 0);
        RouteDecision decision = routeStrategy.resolve(ctx);
        log.debug("StartNode 策略决策 nodeKey={} decision={} targets={}",
                currentNodeKey, decision.kind(), decision.targets());
        // ④ 翻译为 KernelSignal（MOVE 单目标 / FORK 扇出 / NONE 兜底），由 Kernel 推进 Token。
        return new NodeExecutionResult(changeSet, RouteSignals.toSignals(decision, null));
    }
}